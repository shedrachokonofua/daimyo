//! The `Store`: two PostgreSQL pools, RLS session setup and singleton locks.

use std::fmt;
use std::str::FromStr;

use sqlx::Connection;
use sqlx::postgres::{PgConnection, PgPool, PgPoolOptions};
use sqlx::{Postgres, Transaction};

use daimyo_types::ids::{IdError, OrgName};

use crate::error::{Result, StoreError};
use crate::lock::{AdvisoryLockGuard, LockKey};

/// Daimyo's database access: one RLS-enforced pool for request handlers and one
/// `BYPASSRLS` pool for the cross-org loops (P6).
pub struct Store {
    api: PgPool,
    engine: PgPool,
    engine_url: String,
}

impl Store {
    /// Connects both pools; `api_url` must be the RLS-enforced role and
    /// `engine_url` the `BYPASSRLS` role.
    pub async fn connect(api_url: &str, engine_url: &str) -> Result<Self> {
        let api = PgPoolOptions::new()
            .max_connections(10)
            .connect(api_url)
            .await?;
        let engine = PgPoolOptions::new()
            .max_connections(10)
            .connect(engine_url)
            .await?;
        Ok(Self {
            api,
            engine,
            engine_url: engine_url.to_owned(),
        })
    }

    /// Runs the pending migrations as the schema owner.
    pub async fn migrate(owner_url: &str) -> Result<()> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(owner_url)
            .await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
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

    /// Another handle on the same pools.
    ///
    /// Pools are reference-counted, so the controller's watches can each hold
    /// one without opening new connections.
    pub fn share(&self) -> Self {
        Self {
            api: self.api.clone(),
            engine: self.engine.clone(),
            engine_url: self.engine_url.clone(),
        }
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

/// Creates an empty database named `daimyo_test_<ulid>` on the server `admin_url`
/// points at and returns a URL for it as the same role.
///
/// Tests use this so each one migrates its own database and can run in parallel.
pub async fn create_test_database(admin_url: &str) -> Result<String> {
    let name = format!(
        "daimyo_test_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut conn = PgConnection::connect(admin_url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut conn)
        .await?;
    conn.close().await?;
    Ok(replace_database(admin_url, &name))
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
