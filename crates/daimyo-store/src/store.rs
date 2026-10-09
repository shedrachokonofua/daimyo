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
        sqlx::query("SET LOCAL app.org_id = $1")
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
