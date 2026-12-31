//! Per-org NATS connections and the JetStream streams of §12.2 (P7).

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use async_nats::jetstream::Context;
use async_nats::jetstream::stream::{Config, RetentionPolicy};
use daimyo_types::events::SESSION_LOG_TOKEN;
use daimyo_types::ids::OrgName;

use crate::error::{Error, Result};

/// How long `TASKS`, `SESSIONLOG`, `WORKFLOWS` and `AUDIT` keep messages (§12.2).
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

/// TLS options for a NATS connection.
///
/// Setting any field requires TLS (`require_tls(true)`). `ca_file` verifies the
/// server certificate against a custom root CA (for example `step-ca`); setting
/// both `client_cert_file` and `client_key_file` enables mutual TLS so
/// `nats-server` (`verify_and_map: true`) can authenticate the client directly
/// from its certificate SAN without a static password.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NatsTls {
    /// PEM root CA bundle used to verify the NATS server certificate.
    pub ca_file: Option<PathBuf>,
    /// PEM client certificate chain for mutual TLS.
    pub client_cert_file: Option<PathBuf>,
    /// PEM client private key matching [`Self::client_cert_file`].
    pub client_key_file: Option<PathBuf>,
}

impl NatsTls {
    /// Reads optional TLS/mTLS file paths from the dev/test environment
    /// (`DAIMYO_TEST_NATS_CA_FILE`, `DAIMYO_TEST_NATS_CLIENT_CERT_FILE`,
    /// `DAIMYO_TEST_NATS_CLIENT_KEY_FILE`). Unset or empty variables stay `None`,
    /// keeping plaintext local/CI test brokers unchanged.
    #[must_use]
    pub fn from_test_env() -> Self {
        let path = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        };
        Self {
            ca_file: path("DAIMYO_TEST_NATS_CA_FILE"),
            client_cert_file: path("DAIMYO_TEST_NATS_CLIENT_CERT_FILE"),
            client_key_file: path("DAIMYO_TEST_NATS_CLIENT_KEY_FILE"),
        }
    }
}

/// JetStream replication and retention settings for Daimyo's per-org streams.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamPolicy {
    /// Replication factor (`num_replicas`) for every per-org stream.
    pub replicas: usize,
    /// Maximum age for `TASKS-<org>` and `SESSIONLOG-<org>` messages: a
    /// session's log is the same execution history, regrouped.
    pub tasks_max_age: Duration,
    /// Maximum age for `WORKFLOWS-<org>` messages.
    pub workflows_max_age: Duration,
    /// Maximum age for `AUDIT-<org>` messages.
    pub audit_max_age: Duration,
    /// Maximum age for unacknowledged `TRIGGERS-<org>` work-queue messages.
    pub triggers_max_age: Duration,
}

impl Default for StreamPolicy {
    fn default() -> Self {
        Self {
            replicas: 1,
            tasks_max_age: LIMITS_MAX_AGE,
            workflows_max_age: LIMITS_MAX_AGE,
            audit_max_age: LIMITS_MAX_AGE,
            triggers_max_age: TRIGGERS_MAX_AGE,
        }
    }
}

/// Connection options for one NATS account (P7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NatsConn {
    /// Server URL, e.g. `nats://localhost:4222` or `tls://nats.internal:4222`.
    pub url: String,
    /// How this connection authenticates; the user picks the account.
    pub auth: NatsAuth,
    /// Optional TLS root CA and client certificate/key paths for TLS or mTLS.
    pub tls: NatsTls,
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
    /// Replication and retention policy applied when reconciling per-org streams.
    pub streams: StreamPolicy,
}

/// A JetStream [`Context`] per distinct NATS connection, keyed by org (P7).
#[derive(Clone)]
pub struct NatsRouter {
    default: (async_nats::Client, Context),
    orgs: HashMap<OrgName, (async_nats::Client, Context)>,
    streams: StreamPolicy,
}

impl NatsRouter {
    /// Connects the default account and every per-org override.
    pub async fn connect(cfg: &NatsConfig) -> Result<Self> {
        let default = connect_context(&cfg.default).await?;
        let mut orgs = HashMap::with_capacity(cfg.orgs.len());
        for (org, conn) in &cfg.orgs {
            orgs.insert(org.clone(), connect_context(conn).await?);
        }
        Ok(Self {
            default,
            orgs,
            streams: cfg.streams.clone(),
        })
    }

    /// Creates or reconciles `org`'s JetStream streams using this router's [`StreamPolicy`].
    pub async fn ensure_streams(&self, org: &OrgName) -> Result<()> {
        ensure_streams_with(self.for_org(org), org, &self.streams).await
    }

    /// The [`StreamPolicy`] applied by [`Self::ensure_streams`].
    pub fn stream_policy(&self) -> &StreamPolicy {
        &self.streams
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
    let wants_tls = conn.url.starts_with("tls://")
        || conn.tls.ca_file.is_some()
        || conn.tls.client_cert_file.is_some()
        || conn.tls.client_key_file.is_some();
    if wants_tls {
        let _ = async_nats::rustls::crypto::aws_lc_rs::default_provider().install_default();
        options = options.require_tls(true);
    }
    if let Some(ca_file) = &conn.tls.ca_file {
        options = options.add_root_certificates(ca_file.clone());
    }
    if let (Some(cert_file), Some(key_file)) =
        (&conn.tls.client_cert_file, &conn.tls.client_key_file)
    {
        options = options.add_client_certificate(cert_file.clone(), key_file.clone());
    }
    let client = options
        .connect(&conn.url)
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    let context = async_nats::jetstream::new(client.clone());
    Ok((client, context))
}

/// Creates or reconciles the org's `TASKS`, `SESSIONLOG`, `WORKFLOWS`,
/// `TRIGGERS` and `AUDIT` streams (§12.2), so every durable subject Daimyo
/// publishes lands in one. Live deltas use core NATS and must never overlap
/// these streams.
///
/// `TASKS` retains `daimyo.<org>.tasks.>`, `daimyo.<org>.sessions.>`,
/// `daimyo.<org>.sandboxes.>`, `daimyo.<org>.swarms.>`, `daimyo.<org>.costs.>`,
/// `daimyo.<org>.machines.>` and `daimyo.<org>.stores.>` (execution events).
/// `SESSIONLOG` retains `daimyo.<org>.sessionlog.>`, one subject per session
/// carrying its whole log in log order. It is a stream of its own because its
/// messages reuse the CloudEvent ids of the task and session events they
/// copy, and JetStream deduplicates `Nats-Msg-Id` stream-wide: in `TASKS`
/// the copy would be dropped as a duplicate of the original. `WORKFLOWS`
/// retains `daimyo.<org>.workflows.>` and `daimyo.<org>.approvals.>`. `TRIGGERS`
/// is a work queue over `daimyo.<org>.ext.>`. `AUDIT` retains `daimyo.<org>.audit`;
/// the PostgreSQL hash chain stays the audit source of truth (§15.2). Every stream
/// deduplicates message ids for at least two minutes, `TRIGGERS` for 15 minutes.
///
/// A missing stream is created. An existing stream whose subjects, retention,
/// max age, duplicate window or replica count differ from the policy is updated
/// in place, so new settings reach running deployments; its other settings are
/// kept. A second call is a no-op.
pub async fn ensure_streams(js: &Context, org: &OrgName) -> Result<()> {
    ensure_streams_with(js, org, &StreamPolicy::default()).await
}

/// Creates or reconciles the org's streams using an explicit [`StreamPolicy`].
pub async fn ensure_streams_with(js: &Context, org: &OrgName, policy: &StreamPolicy) -> Result<()> {
    for config in stream_configs(org, policy) {
        ensure_one(js, config).await?;
    }
    Ok(())
}

/// The §12.2 stream configs for `org` under `policy`.
fn stream_configs(org: &OrgName, policy: &StreamPolicy) -> [Config; 5] {
    let replicas = policy.replicas.max(1);
    [
        Config {
            name: stream_name(org, "TASKS"),
            subjects: vec![
                format!("daimyo.{org}.tasks.>"),
                format!("daimyo.{org}.sessions.>"),
                format!("daimyo.{org}.sandboxes.>"),
                format!("daimyo.{org}.swarms.>"),
                format!("daimyo.{org}.costs.>"),
                format!("daimyo.{org}.machines.>"),
                format!("daimyo.{org}.stores.>"),
            ],
            num_replicas: replicas,
            max_age: policy.tasks_max_age,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
        Config {
            name: stream_name(org, "SESSIONLOG"),
            subjects: vec![format!("daimyo.{org}.{SESSION_LOG_TOKEN}.>")],
            num_replicas: replicas,
            max_age: policy.tasks_max_age,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
        Config {
            name: stream_name(org, "WORKFLOWS"),
            subjects: vec![
                format!("daimyo.{org}.workflows.>"),
                format!("daimyo.{org}.approvals.>"),
            ],
            num_replicas: replicas,
            max_age: policy.workflows_max_age,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
        Config {
            name: stream_name(org, "TRIGGERS"),
            subjects: vec![format!("daimyo.{org}.ext.>")],
            retention: RetentionPolicy::WorkQueue,
            num_replicas: replicas,
            max_age: policy.triggers_max_age,
            duplicate_window: TRIGGERS_DUPLICATE_WINDOW,
            ..Default::default()
        },
        Config {
            name: stream_name(org, "AUDIT"),
            subjects: vec![format!("daimyo.{org}.audit")],
            num_replicas: replicas,
            max_age: policy.audit_max_age,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        },
    ]
}

/// `TASKS-<org>`, `SESSIONLOG-<org>`, `WORKFLOWS-<org>`, `TRIGGERS-<org>` or
/// `AUDIT-<org>`.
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
            updated.num_replicas = wanted.num_replicas;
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
        && current.num_replicas == wanted.num_replicas
        && current.max_age == wanted.max_age
        && current.duplicate_window == wanted.duplicate_window
}

pub(crate) fn stream_missing(err: &async_nats::jetstream::context::GetStreamError) -> bool {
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
    fn stream_configs_never_share_a_subject() {
        // JetStream refuses a stream whose subjects overlap another's, and
        // a published message must land in exactly one stream.
        let org = OrgName::new("alpha").expect("org");
        let configs = stream_configs(&org, &StreamPolicy::default());
        for (i, left) in configs.iter().enumerate() {
            for right in &configs[i + 1..] {
                for a in &left.subjects {
                    for b in &right.subjects {
                        assert!(
                            !subjects_overlap(a, b),
                            "{} {a} overlaps {} {b}",
                            left.name,
                            right.name
                        );
                    }
                }
            }
        }
        let session_log = daimyo_types::events::session_log_subject(
            &org,
            &daimyo_types::ids::SessionId::generate(),
        );
        let owners: Vec<_> = configs
            .iter()
            .filter(|config| {
                config
                    .subjects
                    .iter()
                    .any(|s| subjects_overlap(s, &session_log))
            })
            .map(|config| config.name.as_str())
            .collect();
        assert_eq!(owners, ["SESSIONLOG-alpha"]);
    }

    #[test]
    fn machine_and_store_events_land_in_the_tasks_stream() {
        // Machine events (`machines.<host>`), supervision alerts
        // (`machines.<project>.<id>.alert`) and data store changes
        // (`stores.<store>`) go through the outbox, which retries a subject
        // no stream retains forever.
        let org = OrgName::new("alpha").expect("org");
        for subject in [
            "daimyo.alpha.machines.01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "daimyo.alpha.machines.proj.01J9Z8GYB2M3N4P5Q6R7S8T9V0.alert",
            "daimyo.alpha.stores.quotes",
        ] {
            let owners: Vec<_> = stream_configs(&org, &StreamPolicy::default())
                .into_iter()
                .filter(|config| config.subjects.iter().any(|s| subjects_overlap(s, subject)))
                .map(|config| config.name)
                .collect();
            assert_eq!(owners, ["TASKS-alpha"], "{subject}");
        }
    }

    #[test]
    fn stream_configs_never_retain_live_deltas() {
        for name in ["alpha", "beta"] {
            let org = OrgName::new(name).expect("org");
            let live = format!("daimyo.{org}.live.>");
            for config in stream_configs(&org, &StreamPolicy::default()) {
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
