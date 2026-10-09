//! Per-org NATS connections and the JetStream streams of §12.2 (P7).

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use async_nats::jetstream::Context;
use async_nats::jetstream::stream::{Config, RetentionPolicy};
use daimyo_types::ids::OrgName;

use crate::error::{Error, Result};

/// How long `TASKS` and `WORKFLOWS` keep messages (§12.2).
pub const LIMITS_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// How long `TRIGGERS` keeps an unacknowledged message (§12.2).
pub const TRIGGERS_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// JetStream deduplicates republishes of the same `Nats-Msg-Id` for at least
/// this long, covering a crash between publish and `mark_published` (§12.2).
pub const DUPLICATE_WINDOW: Duration = Duration::from_secs(2 * 60);

/// Connection options for one NATS account (P7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NatsConn {
    /// Server URL, e.g. `nats://localhost:4222`.
    pub url: String,
    /// Optional NATS credentials file for this account.
    pub creds_file: Option<PathBuf>,
}

/// Server config mapping each org to a NATS account (P7).
///
/// Orgs absent from [`NatsConfig::orgs`] use [`NatsConfig::default`]. Dev lists
/// no overrides and shares one account across orgs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NatsConfig {
    /// Connection used for every org without an override.
    pub default: NatsConn,
    /// Per-org connection overrides.
    pub orgs: HashMap<OrgName, NatsConn>,
}

/// A JetStream [`Context`] per distinct NATS connection, keyed by org (P7).
#[derive(Clone)]
pub struct NatsRouter {
    default: Context,
    orgs: HashMap<OrgName, Context>,
}

impl NatsRouter {
    /// Connects the default account and every per-org override.
    pub async fn connect(cfg: &NatsConfig) -> Result<Self> {
        let default = connect_context(&cfg.default).await?;
        let mut orgs = HashMap::with_capacity(cfg.orgs.len());
        for (org, conn) in &cfg.orgs {
            orgs.insert(org.clone(), connect_context(conn).await?);
        }
        Ok(Self { default, orgs })
    }

    /// The JetStream context for `org`: its override, or the default account.
    pub fn for_org(&self, org: &OrgName) -> &Context {
        self.orgs.get(org).unwrap_or(&self.default)
    }

    /// The default account's JetStream context, for probes that have no org.
    pub fn default_context(&self) -> &Context {
        &self.default
    }
}

async fn connect_context(conn: &NatsConn) -> Result<Context> {
    let mut options = async_nats::ConnectOptions::new();
    if let Some(path) = &conn.creds_file {
        options = options.credentials_file(path).await?;
    }
    let client = options
        .connect(&conn.url)
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    Ok(async_nats::jetstream::new(client))
}

/// Creates the org's `TASKS`, `WORKFLOWS` and `TRIGGERS` streams if missing (§12.2).
///
/// `TASKS` retains `daimyo.<org>.tasks.>` for 30 days. `WORKFLOWS` retains
/// `daimyo.<org>.workflows.>` and `daimyo.<org>.approvals.>` for 30 days.
/// `TRIGGERS` is a work queue over `daimyo.<org>.ext.>` with a 7 day max age.
/// Every stream deduplicates message ids for at least two minutes. An existing
/// stream is left as it is, so a second call is a no-op.
pub async fn ensure_streams(js: &Context, org: &OrgName) -> Result<()> {
    ensure_one(
        js,
        Config {
            name: stream_name(org, "TASKS"),
            subjects: vec![format!("daimyo.{org}.tasks.>")],
            max_age: LIMITS_MAX_AGE,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
    )
    .await?;
    ensure_one(
        js,
        Config {
            name: stream_name(org, "WORKFLOWS"),
            subjects: vec![
                format!("daimyo.{org}.workflows.>"),
                format!("daimyo.{org}.approvals.>"),
            ],
            max_age: LIMITS_MAX_AGE,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
    )
    .await?;
    ensure_one(
        js,
        Config {
            name: stream_name(org, "TRIGGERS"),
            subjects: vec![format!("daimyo.{org}.ext.>")],
            retention: RetentionPolicy::WorkQueue,
            max_age: TRIGGERS_MAX_AGE,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// `TASKS-<org>`, `WORKFLOWS-<org>` or `TRIGGERS-<org>`.
pub(crate) fn stream_name(org: &OrgName, kind: &str) -> String {
    format!("{kind}-{org}")
}

async fn ensure_one(js: &Context, config: Config) -> Result<()> {
    match js.get_stream(&config.name).await {
        Ok(_) => Ok(()),
        Err(err) if stream_missing(&err) => {
            js.create_stream(config)
                .await
                .map_err(|err| Error::Nats(Box::new(err)))?;
            Ok(())
        }
        Err(err) => Err(Error::Nats(Box::new(err))),
    }
}

fn stream_missing(err: &async_nats::jetstream::context::GetStreamError) -> bool {
    match err.kind() {
        async_nats::jetstream::context::GetStreamErrorKind::JetStream(js) => {
            js.error_code() == async_nats::jetstream::ErrorCode::STREAM_NOT_FOUND
        }
        _ => false,
    }
}
