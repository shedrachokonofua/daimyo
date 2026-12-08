//! Per-org NATS connections and the JetStream streams of §12.2 (P7).

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use async_nats::jetstream::Context;
use async_nats::jetstream::stream::{Config, RetentionPolicy};
use daimyo_types::ids::OrgName;

use crate::error::{Error, Result};

/// How long `TASKS`, `WORKFLOWS` and `AUDIT` keep messages (§12.2).
pub const LIMITS_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// How long `TRIGGERS` keeps an unacknowledged message (§12.2).
pub const TRIGGERS_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// JetStream deduplicates republishes of the same `Nats-Msg-Id` for at least
/// this long, covering a crash between publish and `delete_published` (§12.2).
pub const DUPLICATE_WINDOW: Duration = Duration::from_secs(2 * 60);
/// `TRIGGERS` deduplicates message ids this long: longer than the 10 minutes
/// a signed webhook timestamp stays acceptable, so a replayed webhook delivery
/// (published under its signature or delivery id) is dropped (§12.4).
pub const TRIGGERS_DUPLICATE_WINDOW: Duration = Duration::from_secs(15 * 60);

/// How a connection authenticates to its NATS account (§7.5, P7).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum NatsAuth {
    /// No credentials: the server's default account (dev, single-account mode).
    #[default]
    None,
    /// A NATS `.creds` file (user JWT plus nkey seed).
    CredsFile(PathBuf),
    /// A user whose password is the contents of `password_file`; one trailing
    /// newline is ignored.
    UserPassword {
        /// NATS user name; the server config places it in one account.
        user: String,
        /// File holding the user's password.
        password_file: PathBuf,
    },
}

/// Connection options for one NATS account (P7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NatsConn {
    /// Server URL, e.g. `nats://localhost:4222`.
    pub url: String,
    /// How this connection authenticates; the user picks the account.
    pub auth: NatsAuth,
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
    default: (async_nats::Client, Context),
    orgs: HashMap<OrgName, (async_nats::Client, Context)>,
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
        &self.orgs.get(org).unwrap_or(&self.default).1
    }

    /// The core NATS client in the same account as `org`'s JetStream context.
    pub fn client_for_org(&self, org: &OrgName) -> &async_nats::Client {
        &self.orgs.get(org).unwrap_or(&self.default).0
    }

    /// The default account's JetStream context, for probes that have no org.
    pub fn default_context(&self) -> &Context {
        &self.default.1
    }

    /// The default account's core NATS client, for org-less traffic such as
    /// the store's wake hints.
    pub fn default_client(&self) -> &async_nats::Client {
        &self.default.0
    }
}

async fn connect_context(conn: &NatsConn) -> Result<(async_nats::Client, Context)> {
    let mut options = async_nats::ConnectOptions::new();
    match &conn.auth {
        NatsAuth::None => {}
        NatsAuth::CredsFile(path) => {
            options = options.credentials_file(path).await?;
        }
        NatsAuth::UserPassword {
            user,
            password_file,
        } => {
            let password = tokio::fs::read_to_string(password_file)
                .await
                .map_err(|source| Error::PasswordFile {
                    path: password_file.clone(),
                    source,
                })?;
            let password = password
                .strip_suffix('\n')
                .map(|p| p.strip_suffix('\r').unwrap_or(p))
                .unwrap_or(&password);
            options = options.user_and_password(user.clone(), password.to_owned());
        }
    }
    let client = options
        .connect(&conn.url)
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    let context = async_nats::jetstream::new(client.clone());
    Ok((client, context))
}

/// Creates or reconciles the org's `TASKS`, `WORKFLOWS`, `TRIGGERS` and
/// `AUDIT` streams (§12.2), so every durable subject Daimyo publishes lands in
/// one. Live deltas use core NATS and must never overlap these streams.
///
/// `TASKS` retains `daimyo.<org>.tasks.>`, `daimyo.<org>.sessions.>`,
/// `daimyo.<org>.sandboxes.>` and `daimyo.<org>.swarms.>` (execution events) for 30 days. `WORKFLOWS`
/// retains `daimyo.<org>.workflows.>` and `daimyo.<org>.approvals.>` for 30
/// days. `TRIGGERS` is a work queue over `daimyo.<org>.ext.>` with a 7 day max
/// age. `AUDIT` retains `daimyo.<org>.audit` for 30 days; the PostgreSQL hash
/// chain stays the audit source of truth (§15.2). Every stream deduplicates
/// message ids for at least two minutes, `TRIGGERS` for 15 minutes.
///
/// A missing stream is created. An existing stream whose subjects, retention,
/// max age or duplicate window differ from the above is updated in place, so
/// new subjects reach running deployments; its other settings are kept. A
/// second call is a no-op.
pub async fn ensure_streams(js: &Context, org: &OrgName) -> Result<()> {
    for config in stream_configs(org) {
        ensure_one(js, config).await?;
    }
    Ok(())
}

/// The §12.2 stream configs for `org`.
fn stream_configs(org: &OrgName) -> [Config; 4] {
    [
        Config {
            name: stream_name(org, "TASKS"),
            subjects: vec![
                format!("daimyo.{org}.tasks.>"),
                format!("daimyo.{org}.sessions.>"),
                format!("daimyo.{org}.sandboxes.>"),
                format!("daimyo.{org}.swarms.>"),
            ],
            max_age: LIMITS_MAX_AGE,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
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
        Config {
            name: stream_name(org, "TRIGGERS"),
            subjects: vec![format!("daimyo.{org}.ext.>")],
            retention: RetentionPolicy::WorkQueue,
            max_age: TRIGGERS_MAX_AGE,
            duplicate_window: TRIGGERS_DUPLICATE_WINDOW,
            ..Default::default()
        },
        Config {
            name: stream_name(org, "AUDIT"),
            subjects: vec![format!("daimyo.{org}.audit")],
            max_age: LIMITS_MAX_AGE,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
    ]
}

/// `TASKS-<org>`, `WORKFLOWS-<org>`, `TRIGGERS-<org>` or `AUDIT-<org>`.
pub(crate) fn stream_name(org: &OrgName, kind: &str) -> String {
    format!("{kind}-{org}")
}

async fn ensure_one(js: &Context, wanted: Config) -> Result<()> {
    match js.get_stream(&wanted.name).await {
        Ok(stream) => {
            let current = &stream.cached_info().config;
            if owned_settings_match(current, &wanted) {
                return Ok(());
            }
            let mut updated = current.clone();
            updated.subjects = wanted.subjects;
            updated.retention = wanted.retention;
            updated.max_age = wanted.max_age;
            updated.duplicate_window = wanted.duplicate_window;
            js.update_stream(updated)
                .await
                .map_err(|err| Error::Nats(Box::new(err)))?;
            Ok(())
        }
        Err(err) if stream_missing(&err) => {
            js.create_stream(wanted)
                .await
                .map_err(|err| Error::Nats(Box::new(err)))?;
            Ok(())
        }
        Err(err) => Err(Error::Nats(Box::new(err))),
    }
}

/// Whether `current` already has every setting this module owns.
fn owned_settings_match(current: &Config, wanted: &Config) -> bool {
    current.subjects == wanted.subjects
        && current.retention == wanted.retention
        && current.max_age == wanted.max_age
        && current.duplicate_window == wanted.duplicate_window
}

fn stream_missing(err: &async_nats::jetstream::context::GetStreamError) -> bool {
    match err.kind() {
        async_nats::jetstream::context::GetStreamErrorKind::JetStream(js) => {
            js.error_code() == async_nats::jetstream::ErrorCode::STREAM_NOT_FOUND
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // For valid NATS patterns, `*` consumes one token and terminal `>` consumes
    // one or more. Compare their languages, not a sample concrete subject.
    fn subjects_overlap(left: &str, right: &str) -> bool {
        let mut left = left.split('.');
        let mut right = right.split('.');
        loop {
            match (left.next(), right.next()) {
                (None, None) => return true,
                (Some(_), None) | (None, Some(_)) => return false,
                (Some(">"), Some(_)) | (Some(_), Some(">")) => return true,
                (Some(a), Some(b)) if a == b || a == "*" || b == "*" => {}
                _ => return false,
            }
        }
    }

    #[test]
    fn subject_overlap_obeys_token_wildcards() {
        for (left, right, overlaps) in [
            ("a.*.c", "a.b.c", true),
            ("a.*.c", "a.b.d.c", false),
            ("a.*", "a", false),
            ("a.>", "a", false),
            ("a.>", "a.b", true),
            ("a.>", "a.b.c", true),
            ("a.*", "a.>", true),
            ("a.*.>", "a.b", false),
            ("a.*.>", "a.b.c", true),
            ("a.>", "b.>", false),
            ("a.b", "a.b", true),
            ("a.b", "a.bc", false),
        ] {
            assert_eq!(subjects_overlap(left, right), overlaps, "{left} / {right}");
            assert_eq!(subjects_overlap(right, left), overlaps, "{right} / {left}");
        }
    }

    #[test]
    fn live_namespace_rejects_broad_patterns_but_accepts_tasks() {
        let live = "daimyo.alpha.live.>";
        for broad in [
            ">",
            "daimyo.>",
            "daimyo.*.>",
            "daimyo.alpha.>",
            "daimyo.alpha.*.>",
            "daimyo.*.live.>",
            "daimyo.alpha.live.*.*",
            "daimyo.alpha.live.sessions.*",
        ] {
            assert!(subjects_overlap(broad, live), "must reject {broad}");
        }
        for safe in [
            "daimyo.alpha.tasks.>",
            "daimyo.*.tasks.>",
            "daimyo.alpha.sessions.>",
            "daimyo.beta.live.>",
            "daimyo.alpha.live",
        ] {
            assert!(!subjects_overlap(safe, live), "must accept {safe}");
        }
    }

    #[test]
    fn stream_configs_never_retain_live_deltas() {
        for name in ["alpha", "beta"] {
            let org = OrgName::new(name).expect("org");
            let live = format!("daimyo.{org}.live.>");
            for config in stream_configs(&org) {
                for subject in &config.subjects {
                    assert!(
                        !subjects_overlap(subject, &live),
                        "stream {} captures live deltas through {subject}",
                        config.name,
                    );
                }
            }
        }
    }
}
