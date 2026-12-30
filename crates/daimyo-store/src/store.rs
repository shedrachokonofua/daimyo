//! The `Store`: the PostgreSQL pools, RLS session setup and singleton locks.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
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

/// How the names of migrations begin that servers from before them can run
/// beside (`0150_additive_…`): new tables and optional columns those servers
/// never look at. [`Store::migrate`] accepts them from newer images.
const ADDITIVE: &str = "additive ";

/// The most connections the audit pool opens.
///
/// Decision audits are short single-row transactions, so a handful serves every
/// concurrent request; the pool only has to exist apart from the engine pool.
const AUDIT_POOL_SIZE: u32 = 4;

/// The longest an audit pool statement waits for any database lock.
///
/// Request-path audit inserts take no org-wide advisory lock, so this timeout
/// bounds unexpected DDL or table lock waits instead of letting an audit write
/// hang indefinitely.
const AUDIT_LOCK_TIMEOUT: &str = "15s";

/// Maximum time DDL statements inside [`Store::migrate`] may wait for a table
/// lock before failing fast rather than queueing production queries behind
/// an open old-replica transaction (R3 Follow-up 4).
const MIGRATE_LOCK_TIMEOUT: &str = "5s";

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

/// How often PostgreSQL checks, while a statement runs or waits for a lock,
/// that the client is still there. Without the check, the backend of a server
/// that exited holds its connection slot until the statement ends.
const CLIENT_CHECK: (&str, &str) = ("client_connection_check_interval", "1s");

#[derive(Default)]
struct LockProbe {
    conn: Option<PgConnection>,
    closed: bool,
}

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
    lock_probe: Arc<tokio::sync::Mutex<LockProbe>>,
    engine_url: String,
    wakes: Arc<WakeBus>,
}

/// Which PostgreSQL logs are also copied to a JetStream stream for outside
/// readers (§12.2). Daimyo itself reads neither copy.
///
/// Every pooled connection carries the choice as a setting, so the insert that
/// queues a copy decides in SQL and no caller has to pass it along.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamCopies {
    /// Linked audit records on `daimyo.<org>.audit`.
    pub audit: bool,
    /// Every session's log on `daimyo.<org>.sessionlog.<session>`.
    pub session_log: bool,
}

impl Default for StreamCopies {
    fn default() -> Self {
        Self {
            audit: false,
            session_log: true,
        }
    }
}

impl StreamCopies {
    fn apply(self, options: PgConnectOptions) -> PgConnectOptions {
        let switch = |on: bool| if on { "on" } else { "off" };
        options.options([
            ("daimyo.publish_audit", switch(self.audit)),
            ("daimyo.publish_session_log", switch(self.session_log)),
        ])
    }
}

impl Store {
    /// [`Store::connect_with`] with the default [`StreamCopies`].
    pub async fn connect(api_url: &str, engine_url: &str) -> Result<Self> {
        Self::connect_with(api_url, engine_url, StreamCopies::default()).await
    }

    /// Connects the pools; `api_url` must be the RLS-enforced role and
    /// `engine_url` the `BYPASSRLS` role.
    ///
    /// Wakes stay in this process until [`Store::wake_over_nats`] attaches a
    /// client.
    pub async fn connect_with(
        api_url: &str,
        engine_url: &str,
        copies: StreamCopies,
    ) -> Result<Self> {
        let engine_options = copies
            .apply(PgConnectOptions::from_str(engine_url)?)
            .options([CLIENT_CHECK]);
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
            .connect_with(
                copies
                    .apply(PgConnectOptions::from_str(api_url)?)
                    .options([CLIENT_CHECK]),
            )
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
            lock_probe: Arc::new(tokio::sync::Mutex::new(LockProbe::default())),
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
    ///
    /// A database a newer image has migrated is accepted if each migration
    /// this image lacks is newer than its own and [`ADDITIVE`]; any other
    /// unknown one fails the call before anything changes.
    pub async fn migrate(owner_url: &str) -> Result<()> {
        let options = PgConnectOptions::from_str(owner_url)?
            .options([("lock_timeout", MIGRATE_LOCK_TIMEOUT)]);
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        let mut migrator =
            sqlx::migrate::Migrator::with_migrations(MIGRATOR.iter().cloned().collect());
        let newer = newer_additive_migrations(&pool).await?;
        if !newer.is_empty() {
            tracing::warn!(versions = ?newer, "the database was migrated by a newer image, which only added to it");
            migrator.set_ignore_missing(true);
        }
        migrator.run(&pool).await?;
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

    /// A stable read-only snapshot for projections assembled across queries.
    pub async fn engine_snapshot(&self) -> Result<Transaction<'_, Postgres>> {
        Ok(self
            .engine
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?)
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

    /// Appends `rec` to its org's audit table in a transaction of its own.
    ///
    /// The record commits whatever the caller's transactions do, so a refused
    /// request that rolls its work back still leaves its denial in the audit
    /// log. It runs on the dedicated audit pool: callers authorize while
    /// holding an engine transaction, and taking a second engine connection
    /// there could exhaust the engine pool with every holder waiting on the
    /// next. No org-wide lock is taken; the background audit linker links the
    /// committed row off the request path.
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
            lock_probe: self.lock_probe.clone(),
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

    /// Closes the pools, waiting until every connection returns. Clones share
    /// the pools, so this closes theirs too.
    ///
    /// Every pool closes at once: a connection that never returns keeps this
    /// call waiting but no other pool open, so the caller may bound it.
    pub async fn close(&self) {
        // The probe is in the join too: taking it can wait on a probe in
        // progress, which must not hold back the pools.
        let lock_probe = async {
            let probe_conn = {
                let mut probe = self.lock_probe.lock().await;
                probe.closed = true;
                probe.conn.take()
            };
            if let Some(conn) = probe_conn {
                let _ = conn.close().await;
            }
        };
        tokio::join!(
            lock_probe,
            self.api.close(),
            self.engine.close(),
            self.audit.close(),
            self.cleanup.close(),
            self.git_identity.close(),
            self.health.close(),
        );
    }

    /// Tries to take a session-level advisory lock on a dedicated connection
    /// (D17); `None` means another replica already holds it.
    ///
    /// Failed probes reuse one lazily opened non-pool connection per [`Store`]
    /// so standby polls do not churn TLS handshakes or drop sockets without
    /// terminating the session. A connection returns to `lock_probe` only after
    /// `pg_try_advisory_lock` returns `Ok(false)`; errors, cancellations, and
    /// successful acquisitions never return a potentially locked connection.
    pub async fn try_advisory_lock(&self, key: LockKey) -> Result<Option<AdvisoryLockGuard>> {
        let (mut conn, reused) = match self.lock_probe.lock().await.conn.take() {
            Some(conn) => (conn, true),
            None => (PgConnection::connect(&self.engine_url).await?, false),
        };
        let acquired = match sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
            .bind(key.as_i64())
            .fetch_one(&mut conn)
            .await
        {
            Ok(acquired) => acquired,
            Err(_) if reused => {
                // Close the stale socket before retrying so any lock the server
                // may have granted on that session is released first.
                drop(conn);
                conn = PgConnection::connect(&self.engine_url).await?;
                sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
                    .bind(key.as_i64())
                    .fetch_one(&mut conn)
                    .await?
            }
            Err(err) => return Err(err.into()),
        };
        if acquired {
            Ok(Some(AdvisoryLockGuard::new(conn, key)))
        } else {
            let surplus = {
                let mut probe = self.lock_probe.lock().await;
                if !probe.closed && probe.conn.is_none() {
                    probe.conn = Some(conn);
                    None
                } else {
                    Some(conn)
                }
            };
            if let Some(conn) = surplus {
                let _ = conn.close().await;
            }
            Ok(None)
        }
    }
}

/// The applied migrations this image lacks, if it can run beside all of them;
/// none otherwise.
async fn newer_additive_migrations(pool: &PgPool) -> Result<Vec<i64>> {
    let migrated: bool = sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
        .fetch_one(pool)
        .await?;
    if !migrated {
        return Ok(Vec::new());
    }
    let applied: Vec<(i64, String)> =
        sqlx::query_as("SELECT version, description FROM _sqlx_migrations ORDER BY version")
            .fetch_all(pool)
            .await?;
    let own_newest = MIGRATOR.iter().map(|own| own.version).max().unwrap_or(0);
    let unknown: Vec<_> = applied
        .into_iter()
        .filter(|(version, _)| !MIGRATOR.version_exists(*version))
        .collect();
    let harmless = unknown
        .iter()
        .all(|(version, name)| *version > own_newest && name.starts_with(ADDITIVE));
    Ok(if harmless {
        unknown.into_iter().map(|(version, _)| version).collect()
    } else {
        Vec::new()
    })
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
/// See [`TestDatabase`] for when it is dropped.
pub async fn create_test_database(admin_url: &str) -> Result<String> {
    Ok(TestDatabase::create(admin_url).await?.url)
}

/// The database every test database is copied from.
const TEST_TEMPLATE: &str = "daimyo_test_template";

/// Creates the database `name` as a copy of the migrated template.
///
/// The schema is migrated once into [`TEST_TEMPLATE`]; a copy of it costs far
/// less than a migration. Copies run at the same time under a shared advisory
/// lock, and only (re)building the template takes that lock exclusively.
///
/// Databases left behind by a killed test task are dropped first, once their
/// ULID timestamp is older than [`TEST_DATABASE_MAX_AGE`], so a long-lived dev
/// server does not accumulate them.
async fn copy_test_template(admin_url: &str, name: &str) -> Result<()> {
    // The migration fingerprint: the version and checksum of every migration
    // the binary embeds. Rebuilding on drift (a new, renumbered or edited
    // migration) keeps a stale template from ever serving a test whose code
    // expects another schema.
    let mut fingerprint = Sha256::new();
    for migration in MIGRATOR.iter() {
        fingerprint.update(migration.version.to_be_bytes());
        fingerprint.update(&migration.checksum);
    }
    let fingerprint = hex::encode(fingerprint.finalize());

    // The session holds the locks, so ending it on any error releases them.
    let mut conn = PgConnection::connect(admin_url).await?;
    drop_stale_test_databases(&mut conn).await;
    template_lock(&mut conn, "pg_advisory_lock_shared").await?;
    while template_fingerprint(&mut conn).await?.as_ref() != Some(&fingerprint) {
        template_lock(&mut conn, "pg_advisory_unlock_shared").await?;
        template_lock(&mut conn, "pg_advisory_lock").await?;
        // Another process may have built it while this one waited. Then the
        // exclusive lock goes at once, so the copies that waited run together.
        let build = template_fingerprint(&mut conn).await?.as_ref() != Some(&fingerprint);
        if build {
            build_test_template(admin_url, &mut conn, &fingerprint).await?;
            // Nobody may replace the new template before it is copied here.
            template_lock(&mut conn, "pg_advisory_lock_shared").await?;
        }
        template_lock(&mut conn, "pg_advisory_unlock").await?;
        if !build {
            template_lock(&mut conn, "pg_advisory_lock_shared").await?;
        }
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE {name} TEMPLATE {TEST_TEMPLATE}"
    )))
    .execute(&mut conn)
    .await?;
    conn.close().await?;
    Ok(())
}

/// Calls the advisory lock function `function` with [`TEST_TEMPLATE_LOCK`].
async fn template_lock(conn: &mut PgConnection, function: &'static str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!("SELECT {function}($1)")))
        .bind(TEST_TEMPLATE_LOCK)
        .execute(conn)
        .await?;
    Ok(())
}

/// The fingerprint the template was built with; `None` when it is missing or
/// its build never finished.
///
/// It is the comment on the database, which can be read without connecting to
/// the template: PostgreSQL refuses to copy a database that is in use.
async fn template_fingerprint(conn: &mut PgConnection) -> Result<Option<String>> {
    let comment: Option<Option<String>> = sqlx::query_scalar(
        "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = $1",
    )
    .bind(TEST_TEMPLATE)
    .fetch_optional(conn)
    .await?;
    Ok(comment.flatten())
}

/// Replaces the template with a freshly migrated one. The caller holds the
/// exclusive lock.
async fn build_test_template(
    admin_url: &str,
    conn: &mut PgConnection,
    fingerprint: &str,
) -> Result<()> {
    for statement in [
        format!("DROP DATABASE IF EXISTS {TEST_TEMPLATE} WITH (FORCE)"),
        format!("CREATE DATABASE {TEST_TEMPLATE}"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut *conn)
            .await?;
    }
    Store::migrate(&replace_database(admin_url, TEST_TEMPLATE)).await?;
    // Written last: it marks the build as complete.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "COMMENT ON DATABASE {TEST_TEMPLATE} IS '{fingerprint}'"
    )))
    .execute(conn)
    .await?;
    Ok(())
}

/// A test database that is dropped when the thread that created it ends, which
/// for a test is right after the test.
///
/// The thread owns the database, not this value. A test drops its values inside
/// its own async runtime, and dropping the database there can stall the server:
/// `DROP DATABASE` waits for every connection that is still logging in, and a
/// login from a pool of the blocked runtime never finishes. Create it on the
/// test's own thread: a `spawn_blocking` thread can end in the middle of a test.
pub struct TestDatabase {
    /// The database URL as the same role the admin URL names.
    pub url: String,
}

impl TestDatabase {
    /// Creates a migrated test database, a copy of one shared template.
    pub async fn create(admin_url: &str) -> Result<Self> {
        let name = Self::reserve(admin_url);
        copy_test_template(admin_url, &name).await?;
        Ok(Self {
            url: replace_database(admin_url, &name),
        })
    }

    /// Creates an empty database, for tests of the migrations themselves.
    pub async fn create_empty(admin_url: &str) -> Result<Self> {
        let name = Self::reserve(admin_url);
        let mut conn = PgConnection::connect(admin_url).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        Ok(Self {
            url: replace_database(admin_url, &name),
        })
    }

    /// Names a database that this thread drops when it ends. That is settled
    /// before the database exists, so a creation cut short leaves none behind.
    fn reserve(admin_url: &str) -> String {
        thread_local! {
            static OWNED: std::cell::RefCell<Vec<DropDatabase>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        let name = format!(
            "daimyo_test_{}",
            ulid::Ulid::generate().to_string().to_lowercase()
        );
        OWNED.with_borrow_mut(|owned| {
            owned.push(DropDatabase {
                admin_url: admin_url.to_owned(),
                name: name.clone(),
            });
        });
        name
    }

    /// Does nothing: dropping the database disconnects the test's pools.
    pub fn with_pools(self, _pools: &Store) -> Self {
        self
    }
}

/// Drops the database `name` when it is dropped itself.
///
/// The drop is waited for: a test runner that gives each test a process exits
/// right after the test, and would otherwise leave every database behind.
struct DropDatabase {
    admin_url: String,
    name: String,
}

impl Drop for DropDatabase {
    fn drop(&mut self) {
        let admin_url = std::mem::take(&mut self.admin_url);
        let name = std::mem::take(&mut self.name);
        // A thread of its own: the runtime needs thread-locals, which the
        // ending thread may have destroyed already.
        let dropped = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let Ok(mut conn) = PgConnection::connect(&admin_url).await else {
                    return;
                };
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
                )))
                .execute(&mut conn)
                .await;
            });
        })
        .join();
        // A database that could not be dropped is reaped by a later test.
        drop(dropped);
    }
}

/// A `pg_advisory_lock` key guarding [`TEST_TEMPLATE`] across every parallel
/// test process. Negative to stay clear of the [`LockKey`] range.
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
