//! The `Store`: the PostgreSQL pools, RLS session setup and singleton locks.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use sqlx::Connection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{Postgres, Transaction};

use daimyo_types::ids::{IdError, OrgName};

use crate::audit::{self, AuditRecord, AuditRow};
use crate::error::{Result, StoreError};
use crate::lock::{AdvisoryLockGuard, LockKey};
use crate::log_wake::WakeBus;

/// The migrations in `./migrations`, embedded at build time.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// The most connections the audit pool opens.
///
/// Decision audits are short single-row transactions, so a handful serves every
/// concurrent request; the pool only has to exist apart from the engine pool.
const AUDIT_POOL_SIZE: u32 = 4;

/// The longest an audit append waits for its org's chain lock.
///
/// Every chain holder commits within one short transaction, so a wait this
/// long means the caller holds the lock itself (it appended in a transaction
/// still open, then authorized). The append then fails, and the request with
/// it, instead of waiting forever.
const AUDIT_LOCK_TIMEOUT: &str = "15s";

/// The most connections the Deskplane cleanup pool opens.
///
/// Claims, completions and retries are short single-statement queries around
/// an external release call. A handful serves the 16-way worker batch while
/// keeping cleanup from competing with admission and terminal completion for
/// the lease/engine pool. The pool is lazy, so disabled cleanup opens nothing.
const CLEANUP_POOL_SIZE: u32 = 4;

/// Reconciliation holds cross-replica locks across GitLab requests. Keep its
/// capacity separate from both engine work and Deskplane cleanup.
const GIT_IDENTITY_POOL_SIZE: u32 = 4;

/// How long the API, engine and GitLab identity pools wait for a connection.
///
/// Engine/API holders run short statements; GitLab reconciliation may wait
/// on its provider. Fail an overloaded pool promptly rather than queueing
/// requests behind sqlx's 30 s default.
const POOL_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

/// Daimyo's database access: one RLS-enforced pool for request handlers, one
/// `BYPASSRLS` pool for the cross-org loops (P6), a small `BYPASSRLS` pool
/// reserved for authorization audits, a small lazy `BYPASSRLS` pool for
/// Deskplane cleanup, a lazy GitLab identity pool, and a readiness pool.
///
/// Every pool a write can use hands its connections' committed wake marks to
/// the store's [`WakeBus`] as they return (see [`crate::log_wake`]).
#[derive(Clone)]
pub struct Store {
    api: PgPool,
    engine: PgPool,
    audit: PgPool,
    cleanup: PgPool,
    git_identity: PgPool,
    health: PgPool,
    engine_url: String,
    wakes: Arc<WakeBus>,
}

impl Store {
    /// Connects the pools; `api_url` must be the RLS-enforced role and
    /// `engine_url` the `BYPASSRLS` role.
    ///
    /// Wakes stay in this process until [`Store::wake_over_nats`] attaches a
    /// client.
    pub async fn connect(api_url: &str, engine_url: &str) -> Result<Self> {
        let engine_options = PgConnectOptions::from_str(engine_url)?;
        let wakes = Arc::new(WakeBus::new(format!(
            "{:?}",
            (
                engine_options.get_host(),
                engine_options.get_port(),
                engine_options.get_database()
            )
        )));
        let api = waking(&wakes)
            .max_connections(10)
            .acquire_timeout(POOL_ACQUIRE_TIMEOUT)
            .connect(api_url)
            .await?;
        let engine = waking(&wakes)
            .max_connections(10)
            .acquire_timeout(POOL_ACQUIRE_TIMEOUT)
            .connect_with(engine_options.clone())
            .await?;
        let audit = waking(&wakes)
            .max_connections(AUDIT_POOL_SIZE)
            .connect_lazy_with(
                engine_options
                    .clone()
                    .options([("lock_timeout", AUDIT_LOCK_TIMEOUT)]),
            );
        let cleanup = waking(&wakes)
            .max_connections(CLEANUP_POOL_SIZE)
            .connect_lazy_with(engine_options.clone());
        let git_identity = waking(&wakes)
            .max_connections(GIT_IDENTITY_POOL_SIZE)
            .acquire_timeout(POOL_ACQUIRE_TIMEOUT)
            .connect_lazy_with(engine_options.clone());
        let health = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(engine_options);
        Ok(Self {
            api,
            engine,
            audit,
            cleanup,
            git_identity,
            health,
            engine_url: engine_url.to_owned(),
            wakes,
        })
    }

    /// Publishes this store's wakes over `client` (core NATS) and receives
    /// them from there, so every replica on the database sees them.
    ///
    /// Call it right after [`Store::connect`], before any
    /// [`crate::log_wake::LogWake`] subscribes: a listener picks its
    /// transport when it starts. Shared handles ([`Store::share`], clones)
    /// follow. A second client is ignored.
    pub fn wake_over_nats(&self, client: async_nats::Client) {
        if !self.wakes.attach_nats(client) {
            tracing::warn!("wakes already publish over NATS; ignoring a second client");
        }
    }

    /// Publishes the wake marks `conn` has committed, for a connection that
    /// is not one of this store's pools (pooled connections publish on
    /// release). Call it outside a transaction.
    pub async fn publish_wakes(&self, conn: &mut PgConnection) -> Result<()> {
        self.wakes.release(conn).await?;
        Ok(())
    }

    /// Runs the pending migrations as the schema owner, then rehashes any
    /// audit rows still on the pre-canonical chain version
    /// ([`crate::audit::rehash_legacy`]), which only the owner may rewrite.
    pub async fn migrate(owner_url: &str) -> Result<()> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(owner_url)
            .await?;
        MIGRATOR.run(&pool).await?;
        let mut conn = pool.acquire().await?;
        let rehashed = crate::audit::rehash_legacy(&mut conn).await?;
        if rehashed > 0 {
            tracing::info!(rows = rehashed, "audit chain rehashed to canonical JSON");
        }
        drop(conn);
        pool.close().await;
        Ok(())
    }

    /// Starts a transaction on the API pool with `app.org_id` set for RLS.
    pub async fn org_tx(&self, org: &OrgName) -> Result<Transaction<'_, Postgres>> {
        let mut tx = self.api.begin().await?;
        // `set_config` rather than `SET LOCAL … = $1`: PostgreSQL rejects
        // parameters in a `SET` statement sent over the extended protocol.
        sqlx::query("SELECT set_config('app.org_id', $1, true)")
            .bind(org.as_str())
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    /// Starts a transaction on the engine pool; every query must filter `org_id`
    /// itself because this role bypasses row-level security.
    pub async fn engine_tx(&self) -> Result<Transaction<'_, Postgres>> {
        Ok(self.engine.begin().await?)
    }

    /// A connection from the engine pool, which bypasses row-level security.
    ///
    /// For reads that are not part of a larger transaction; callers that write
    /// should take [`Store::engine_tx`] instead.
    pub async fn engine_conn(&self) -> Result<sqlx::pool::PoolConnection<Postgres>> {
        Ok(self.engine.acquire().await?)
    }

    /// A connection from the dedicated Deskplane cleanup pool.
    ///
    /// Cleanup holds a database connection only for its short claim,
    /// completion and defer statements, never across the release HTTP call.
    /// Keeping those statements off [`Store::engine_conn`] means a slow
    /// release or a burst of retries cannot starve admission or terminal
    /// completion of engine connections.
    pub async fn cleanup_conn(&self) -> Result<sqlx::pool::PoolConnection<Postgres>> {
        Ok(self.cleanup.acquire().await?)
    }

    /// A bounded connection for cross-replica GitLab identity reconciliation.
    /// Provider waits here cannot consume engine or Deskplane cleanup capacity.
    pub async fn git_identity_conn(&self) -> Result<sqlx::pool::PoolConnection<Postgres>> {
        Ok(self.git_identity.acquire().await?)
    }

    /// `SELECT 1` on the dedicated health connection.
    ///
    /// Readiness asks "is the database reachable", not "is the engine pool
    /// free": probing through the engine pool took every replica out of the
    /// Service whenever that pool was saturated, turning a slow endpoint into
    /// a full outage.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.health).await?;
        Ok(())
    }

    /// Appends `rec` to its org's audit chain in a transaction of its own.
    ///
    /// The record commits whatever the caller's transactions do, so a refused
    /// request that rolls its work back still leaves its denial on the chain.
    /// It runs on the dedicated audit pool: callers authorize while holding an
    /// engine transaction, and taking a second engine connection there could
    /// exhaust the engine pool with every holder waiting on the next.
    ///
    /// The caller must not hold the org's audit lock, that is, must not have
    /// appended to the same org's chain in a transaction still open, or the
    /// append waits on the caller forever.
    pub async fn append_audit(&self, rec: &AuditRecord) -> Result<AuditRow> {
        let mut conn = self.audit.acquire().await?;
        audit::append(&mut conn, rec).await
    }

    /// Another handle on the same pools.
    ///
    /// Pools are reference-counted, so the controller's watches can each hold
    /// one without opening new connections.
    pub fn share(&self) -> Self {
        Self {
            api: self.api.clone(),
            engine: self.engine.clone(),
            audit: self.audit.clone(),
            cleanup: self.cleanup.clone(),
            git_identity: self.git_identity.clone(),
            health: self.health.clone(),
            engine_url: self.engine_url.clone(),
            wakes: self.wakes.clone(),
        }
    }

    pub(crate) fn wake_database_key(&self) -> String {
        self.wakes.database().to_owned()
    }

    pub(crate) fn wake_bus(&self) -> &WakeBus {
        &self.wakes
    }

    /// Closes the pools, waiting until every connection returns.
    ///
    /// [`TestDatabase`] holds a clone and calls this on drop, so the drop's
    /// `DROP DATABASE` never waits on the test's own pooled connections. The
    /// clone shares the pools (reference-counted), so closing through it
    /// closes the test's pools too.
    pub async fn close(&self) {
        self.api.close().await;
        self.engine.close().await;
        self.audit.close().await;
        self.cleanup.close().await;
        self.git_identity.close().await;
        self.health.close().await;
    }

    /// Tries to take a session-level advisory lock on a dedicated connection
    /// (D17); `None` means another replica already holds it.
    pub async fn try_advisory_lock(&self, key: LockKey) -> Result<Option<AdvisoryLockGuard>> {
        let mut conn = PgConnection::connect(&self.engine_url).await?;
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(key.as_i64())
            .fetch_one(&mut conn)
            .await?;
        if acquired {
            Ok(Some(AdvisoryLockGuard::new(conn, key)))
        } else {
            Ok(None)
        }
    }

    /// Acquires a blocking session-level advisory lock scoped to one budget
    /// `(org_id, budget_id)` on a dedicated connection. Dropping the returned
    /// guard closes the connection and releases the lock automatically across
    /// all replicas.
    /// Acquires a per-budget advisory lock on a pooled connection with a bounded
    /// timeout (R2 §2.5), releasing the pool connection between retry polls so
    /// contending callers never exhaust connections outside the pool.
    pub async fn lock_budget_mutation(
        &self,
        org_id: &str,
        budget_id: &str,
    ) -> Result<BudgetMutationLock> {
        let lock_key = format!("daimyo:budget-mut:{org_id}:{budget_id}");
        self.acquire_advisory_lock(&lock_key, std::time::Duration::from_secs(10))
            .await
    }

    /// Acquires a per-workload grant-fence advisory lock on a pooled connection
    /// with a bounded timeout so revocation fencing and live pod grant installs
    /// (`replace_grants`) never race across tasks, sessions, or replicas (R2 §2.3).
    pub async fn lock_workload_grants(
        &self,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<BudgetMutationLock> {
        let lock_key = format!("daimyo:workload-grants:{workload}");
        self.acquire_advisory_lock(&lock_key, std::time::Duration::from_secs(10))
            .await
    }

    async fn acquire_advisory_lock(
        &self,
        lock_key: &str,
        timeout: std::time::Duration,
    ) -> Result<BudgetMutationLock> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut delay = std::time::Duration::from_millis(5);
        loop {
            let mut conn = self.engine.acquire().await?;
            let acquired: bool =
                sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
                    .bind(lock_key)
                    .fetch_one(&mut *conn)
                    .await?;
            if acquired {
                return Ok(BudgetMutationLock {
                    conn: Some(conn),
                    key: lock_key.to_owned(),
                });
            }
            // Drop the pooled connection BEFORE sleeping so contending callers
            // never hold connections idle while waiting.
            drop(conn);
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(StoreError::LockTimeout {
                    key: lock_key.to_owned(),
                });
            }
            tokio::time::sleep(delay.min(deadline - now)).await;
            delay = (delay * 2).min(std::time::Duration::from_millis(50));
        }
    }
}

/// RAII guard holding a session-level PostgreSQL advisory lock on a pooled
/// connection; explicitly unlocks the advisory lock before returning the
/// connection to the pool.
pub struct BudgetMutationLock {
    conn: Option<sqlx::pool::PoolConnection<sqlx::Postgres>>,
    key: String,
}

impl BudgetMutationLock {
    /// Explicitly unlocks the advisory lock and returns the connection to the pool.
    pub async fn unlock(mut self) {
        if let Some(mut conn) = self.conn.take() {
            let _ = sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, 0))")
                .bind(&self.key)
                .execute(&mut *conn)
                .await;
        }
    }
}

impl Drop for BudgetMutationLock {
    fn drop(&mut self) {
        if let Some(mut conn) = self.conn.take() {
            let key = std::mem::take(&mut self.key);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, 0))")
                        .bind(&key)
                        .execute(&mut *conn)
                        .await;
                });
            }
        }
    }
}

/// Pool options whose connections hand their committed wake marks to `wakes`
/// on release.
fn waking(wakes: &Arc<WakeBus>) -> PgPoolOptions {
    let wakes = wakes.clone();
    PgPoolOptions::new().after_release(move |conn, _| {
        let wakes = wakes.clone();
        Box::pin(async move { wakes.release(conn).await })
    })
}

/// Parses an identifier read from the database, mapping rejections to
/// [`StoreError::InvalidId`].
pub(crate) fn parse_id<T: FromStr>(entity: &'static str, id: String) -> Result<T>
where
    T::Err: Into<IdError>,
{
    id.parse::<T>().map_err(|source| StoreError::InvalidId {
        entity,
        id,
        source: source.into(),
    })
}

/// Creates a migrated database named `daimyo_test_<ulid>` on the server `admin_url`
/// points at and returns a URL for it as the same role.
///
/// Tests use this so each one gets its own database and they can run in
/// parallel. The schema is migrated once into a `daimyo_test_template`
/// database and each test database is copied from it with
/// `CREATE DATABASE … TEMPLATE`, which takes ~100 ms instead of the 2+ s a
/// fresh `CREATE DATABASE` plus full migration costs under load.
///
/// The template is rebuilt whenever the migrations on disk drift from what it
/// was built with, tracked in a `daimyo_test_template_meta` table inside the
/// template itself. A session-level advisory lock serializes template builds
/// across parallel tests, so two processes never create or replace it at once.
///
/// Databases left behind by a killed test task are dropped first, once their
/// ULID timestamp is older than [`TEST_DATABASE_MAX_AGE`], so a long-lived dev
/// server does not accumulate them.
pub async fn create_test_database(admin_url: &str) -> Result<String> {
    // The migration fingerprint: the version and checksum of every migration
    // the binary embeds. Rebuilding on drift (a new, renumbered or edited
    // migration) keeps a stale template from ever serving a test whose code
    // expects another schema.
    let migration_versions: String = MIGRATOR
        .iter()
        .map(|m| {
            let checksum: String = m.checksum.iter().map(|b| format!("{b:02x}")).collect();
            format!("{:04} {checksum}\n", m.version)
        })
        .collect();
    const TEMPLATE: &str = "daimyo_test_template";
    let name = format!(
        "daimyo_test_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    // The template lock lives on its own connection for the whole build: the
    // lock is session-level, so running DDL on the locking connection would
    // be fine, but a `conn.close()` mid-build (below, around the migrate)
    // would release the lock early and let a second test drop the template
    // out from under the first. `lock` is never closed or reused until the
    // build commits and the copy below lands.
    let mut lock = PgConnection::connect(admin_url).await?;
    let () = sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(TEST_TEMPLATE_LOCK)
        .execute(&mut lock)
        .await
        .map(|_| ())?;
    let mut conn = PgConnection::connect(admin_url).await?;
    drop_stale_test_databases(&mut conn).await;
    let build = async {
        let template_url = replace_database(admin_url, TEMPLATE);
        let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)")
            .bind(TEMPLATE)
            .fetch_one(&mut conn)
            .await?;
        let current: Option<String> = if exists {
            // The fingerprint lives in the template, not in the maintenance
            // database. Close this connection before copying or rebuilding it.
            let mut template = PgConnection::connect(&template_url).await?;
            let versions = sqlx::query_scalar(
                "SELECT versions FROM daimyo_test_template_meta WHERE id = 1",
            )
            .fetch_optional(&mut template)
            .await;
            template.close().await?;
            match versions {
                // A previous builder may have stopped before writing the marker.
                Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42P01") => None,
                result => result?,
            }
        } else {
            None
        };
        if current.as_deref() != Some(migration_versions.as_str()) {
            // No other backend may be connected to a database that is dropped
            // or used as a template source, so evict everyone first. The
            // template is only ever touched here, under this lock, so the only
            // connections are a previous crashed build's.
            for db in [TEMPLATE, &name] {
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{db}'"
                )))
                .execute(&mut conn)
                .await;
            }
            let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {TEMPLATE}"
            )))
            .execute(&mut conn)
            .await;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE DATABASE {TEMPLATE}"
            )))
            .execute(&mut conn)
            .await?;
            conn.close().await?;
            Store::migrate(&template_url).await?;
            let mut template = PgConnection::connect(&template_url).await?;
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS daimyo_test_template_meta (id int PRIMARY KEY, versions text NOT NULL)",
            )
            .execute(&mut template)
            .await?;
            sqlx::query(
                "INSERT INTO daimyo_test_template_meta (id, versions) VALUES (1, $1) \
                 ON CONFLICT (id) DO UPDATE SET versions = EXCLUDED.versions",
            )
            .bind(&migration_versions)
            .execute(&mut template)
            .await?;
            template.close().await?;
            conn = PgConnection::connect(admin_url).await?;
        }
        // Copying a template needs no other connection on the source; the
        // terminate above covers a crashed build that still holds one.
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{TEMPLATE}'"
        )))
        .execute(&mut conn)
        .await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {name} TEMPLATE {TEMPLATE}"
        )))
        .execute(&mut conn)
        .await?;
        Ok::<_, crate::error::StoreError>(replace_database(admin_url, &name))
    }
    .await;
    // The lock lives on its own connection, which was never closed or reused
    // mid-build: closing it releases the session lock. This tasks even when
    // the build failed, so a dead holder never blocks every later test.
    let _ = lock.close().await;
    build
}

/// A test database that drops itself when the test ends.
///
/// [`create_test_database`] returns the URL; this guard wraps it so a loop of
/// hundreds of tests never leaks hundreds of databases. The drop spawns a
/// thread with its own runtime and admin connection (the test's pools may
/// already be gone), terminates the test's backends and drops the database
/// with `WITH (FORCE)` where the server supports it.
pub struct TestDatabase {
    admin_url: String,
    name: String,
    /// A clone of the test's pools: closing it on drop drains the test's own
    /// pooled connections before `DROP DATABASE` tasks. Set with
    /// [`TestDatabase::with_pools`]; without it the drop still terminates
    /// backends first, which covers tests that never held pools.
    pools: Option<Store>,
    /// The database URL as the same role `admin_url` names.
    pub url: String,
}

impl TestDatabase {
    /// Creates a migrated test database (see [`create_test_database`]).
    pub async fn create(admin_url: &str) -> Result<Self> {
        let url = create_test_database(admin_url).await?;
        let name = url.rsplit('/').next().unwrap_or_default().to_owned();
        Ok(Self {
            admin_url: admin_url.to_owned(),
            name,
            pools: None,
            url,
        })
    }

    /// Registers the test's pools so the drop can close them first.
    pub fn with_pools(mut self, pools: &Store) -> Self {
        self.pools = Some(pools.share());
        self
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let admin_url = self.admin_url.clone();
        let name = self.name.clone();
        let pools = self.pools.take();
        std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                // Close the test's pools first: `DROP DATABASE` below would
                // otherwise wait on the test's own pooled connections. The
                // clone shares the pools, so this drains the test's too.
                if let Some(pools) = pools {
                    pools.close().await;
                }
                let Ok(mut conn) = PgConnection::connect(&admin_url).await else {
                    return;
                };
                // `WITH (FORCE)` (PG 13+) drops backends server-side; the
                // terminate below covers older servers.
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
                )))
                .execute(&mut conn)
                .await;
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

/// A `pg_advisory_lock` key serializing test-template builds across every
/// parallel test process. Negative to stay clear of the [`LockKey`] range.
const TEST_TEMPLATE_LOCK: i64 = -7_301_955_077;

/// How long a leftover test database survives before the next test reaps it.
pub const TEST_DATABASE_MAX_AGE: Duration = Duration::from_secs(30 * 60);

/// Drops `daimyo_test_<ulid>` databases whose ULID timestamp is older than
/// [`TEST_DATABASE_MAX_AGE`].
///
/// A database whose name does not carry a ULID, or whose ULID is in the future,
/// is left alone: it may belong to a test that is running right now.
async fn drop_stale_test_databases(conn: &mut PgConnection) {
    let names: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE 'daimyo_test_%'")
            .fetch_all(&mut *conn)
            .await
            .unwrap_or_default();
    let cutoff = std::time::SystemTime::now() - TEST_DATABASE_MAX_AGE;
    for name in names {
        let Some(stamp) = name.strip_prefix("daimyo_test_") else {
            continue;
        };
        let Ok(ulid) = ulid::Ulid::from_string(stamp) else {
            continue;
        };
        if ulid.datetime() > cutoff {
            continue;
        }
        // Terminate whatever still holds the database open before dropping it.
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{name}'"
        )))
        .execute(&mut *conn)
        .await;
        if let Err(err) = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {name}"
        )))
        .execute(&mut *conn)
        .await
        {
            tracing::warn!(database = %name, error = %err, "could not drop a stale test database");
        }
    }
}

fn replace_database(url: &str, database: &str) -> String {
    match url.rsplit_once('/') {
        Some((prefix, _)) => format!("{prefix}/{database}"),
        None => url.to_owned(),
    }
}

/// Parses a domain enum from its stored text form, mapping rejections to
/// [`StoreError::InvalidValue`].
pub(crate) fn parse_enum<T>(entity: &'static str, value: &str) -> Result<T>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    value.parse::<T>().map_err(|_| StoreError::InvalidValue {
        entity,
        value: value.to_owned(),
    })
}
