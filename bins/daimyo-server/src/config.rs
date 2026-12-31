//! The server's configuration file (`daimyo.toml`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use chrono::NaiveDate;
use daimyo_config::{HarnessImages, RUNNER_AGENT};
use daimyo_engine::EngineConfig;
use daimyo_events::{NatsAuth, NatsTls, StreamPolicy};
use daimyo_identity::OpenBaoAuthMethod;
use daimyo_store::StreamCopies;
use daimyo_types::crd::{HarnessKind, SecretRef};
use serde::Deserialize;
use url::Url;

/// The whole configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Config {
    /// Database connection URLs.
    pub database: DatabaseConfig,
    /// NATS connections (§12.2, P7).
    pub nats: NatsSection,
    /// The base URL this deployment is reachable at.
    pub public_base_url: Url,
    /// Where task tokens are signed (P4).
    pub signer: SignerSection,
    /// The LiteLLM gateway model grants point at (§9.1).
    pub litellm: LiteLlmSection,
    /// Optional model gateway for `model.gateway: true` grants.
    /// Absent refuses gateway model grants instead of falling back to LiteLLM.
    #[serde(default)]
    pub model_gateway: Option<ModelGatewaySection>,
    /// Where the broker reads grant secrets from (§9.1).
    pub secrets: SecretsSection,
    /// The default Git host git grants point at (§9.1, Q2).
    pub git: GitSection,
    /// Kubernetes API endpoint and trust root for grants (§9.1).
    #[serde(default)]
    pub kubernetes: KubernetesSection,
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Socket address of the cluster-internal metrics listener (`GET /metrics`, Q7).
    #[serde(default = "default_metrics_listen")]
    pub metrics_listen: String,
    /// S3-compatible object storage holding archives, artifacts and audit exports (Q5).
    #[serde(default)]
    pub storage: StorageSection,
    /// Audit export recovery settings. Recovery is off until `reconcile_from` is set.
    #[serde(default, rename = "audit_export")]
    pub audit_export: AuditExportSection,
    /// OpenTelemetry OTLP export (§15.4).
    #[serde(default)]
    pub otel: OtelSection,
    /// The Daimyo API URL the sidecar's API grant points at (§9.1).
    pub api_upstream: Url,
    /// Canonical Deskplane release endpoint, separate from the MCP origin.
    #[serde(default)]
    pub deskplane_release_url: Option<Url>,
    /// Extra `Host` values `/mcp` accepts (§14.3), e.g. another ingress
    /// name. The public base URL host, loopback and the `apiUpstream`
    /// Service names are always accepted.
    #[serde(default)]
    pub mcp_allowed_hosts: Vec<String>,
    /// Policy and delivery settings for MCP SEP-3415 webhook event subscriptions.
    #[serde(default)]
    pub mcp_webhooks: McpWebhooksSection,
    /// Where task pods come from.
    pub launcher: LauncherSection,
    /// Always-on static Nix runtime injected into every Kata task/session pod.
    #[serde(default)]
    pub nix: NixSection,
    /// The molecule runner pool (SPEC-0003 §4); absent means this server has
    /// no pool and molecule launches are refused.
    #[serde(default)]
    pub molecule: Option<MoleculeSection>,
    /// How sandbox pods are placed; absent means the launcher defaults.
    #[serde(default)]
    pub sandbox: SandboxSection,
    /// Roles this process serves.
    #[serde(default)]
    pub roles: RolesSection,
    /// The config controller's install scoping (§18).
    #[serde(default)]
    pub controller: ControllerSection,
    /// When true (the default), a revision is `Ready` only if a passing
    /// attestation exists for its image digest and contract (M5, F3).
    /// The dev and e2e configs set this false.
    #[serde(default = "default_true")]
    pub require_attestations: bool,
    /// Built-in harness images declarative agents compile onto (§6.3).
    #[serde(default)]
    pub harness: HarnessSection,
    /// Tool permission policies (§9.4).
    #[serde(default)]
    pub tool_policies: ToolPoliciesSection,
    /// Memory store indexing and dreams (§11c.3).
    #[serde(default)]
    pub memory: MemorySection,
    /// Pluggable search backend (`postgres` default or `delphi`).
    #[serde(default)]
    pub search: SearchSection,
    /// Lost-notification backstop shared by the database work loops.
    #[serde(default)]
    pub polling: PollingSection,
    /// Child-call budgets enforced per parent turn by the agents MCP server.
    #[serde(default)]
    pub agent_calls: daimyo_types::grants::AgentCallLimits,
    /// Task and workflow-runner deadline defaults and maximums (§17).
    #[serde(default)]
    pub deadlines: DeadlinesSection,
}

/// Policy and delivery settings for MCP SEP-3415 webhook event subscriptions.
///
/// Defaults enforce strict public-only SSRF protection and mandatory endpoint
/// verification. Operators in private/homelab networks can explicitly allowlist
/// internal hosts via `allowedHosts` and `privateAllowedHosts`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct McpWebhooksSection {
    /// Hostnames or wildcard patterns (e.g. `*.home.shdr.ch`) exempt from
    /// webhook endpoint challenge verification.
    pub allowed_hosts: Vec<String>,
    /// Hostnames or wildcard patterns permitted to resolve to private/loopback
    /// IP addresses (e.g. in-cluster receivers).
    pub private_allowed_hosts: Vec<String>,
    /// When `true`, allows private/loopback IP addresses for any webhook host.
    pub allow_private_hosts: bool,
    /// Optional PEM CA certificate file trusted for outbound webhook HTTPS calls.
    pub ca_file: Option<PathBuf>,
    /// Maximum active webhook subscriptions per `(org, principal)`.
    pub max_subscriptions_per_principal: Option<usize>,
    /// Whether explicit `ttlMs: null` (no-expiry) subscriptions are allowed.
    pub allow_no_expiry: Option<bool>,
}

impl McpWebhooksSection {
    /// Converts this config section into [`daimyo_api::McpWebhookConfig`].
    pub fn to_api_config(&self) -> Result<daimyo_api::McpWebhookConfig, String> {
        let mut cfg = daimyo_api::McpWebhookConfig {
            allowed_hosts: self.allowed_hosts.clone(),
            private_allowed_hosts: self.private_allowed_hosts.clone(),
            allow_private_hosts: self.allow_private_hosts,
            ..daimyo_api::McpWebhookConfig::default()
        };
        if let Some(max) = self.max_subscriptions_per_principal {
            cfg.max_subscriptions_per_principal = max;
        }
        if let Some(allow_no_expiry) = self.allow_no_expiry {
            cfg.allow_no_expiry = allow_no_expiry;
        }
        if let Some(path) = &self.ca_file {
            let pem = std::fs::read(path).map_err(|err| {
                format!(
                    "mcpWebhooks.caFile {} could not be read: {err}",
                    path.display()
                )
            })?;
            cfg.extra_ca_pem = Some(pem);
        }
        Ok(cfg)
    }
}

/// Kubernetes API configuration; credentials stay in the broker and sidecar.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesSection {
    /// API server reached by the sidecar.
    pub api_server: Url,
    /// PEM CA bundle read by the server when minting a Kubernetes grant.
    pub ca_file: PathBuf,
}

impl Default for KubernetesSection {
    fn default() -> Self {
        Self {
            api_server: Url::parse("https://kubernetes.default.svc")
                .expect("static Kubernetes URL"),
            ca_file: "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt".into(),
        }
    }
}

/// Idle database polling is a backstop; transactional wakes (over NATS) wake
/// work immediately.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PollingSection {
    /// Maximum idle wait in milliseconds when a work wake is lost.
    pub backstop_ms: std::num::NonZeroU64,
}

impl Default for PollingSection {
    fn default() -> Self {
        Self {
            backstop_ms: std::num::NonZeroU64::new(5_000).expect("positive backstop"),
        }
    }
}

impl PollingSection {
    /// The configured lost-wake polling bound.
    pub fn backstop(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.backstop_ms.get())
    }
}

/// PostgreSQL connection URLs.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DatabaseConfig {
    /// The schema owner, which runs migrations.
    pub owner_url: String,
    /// The RLS-enforced role request handlers use (P6).
    pub api_url: String,
    /// The `BYPASSRLS` role the cross-org loops use (P6).
    pub engine_url: String,
}

/// The NATS section of the config.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct NatsSection {
    /// The account every org without an override uses (P7).
    pub default: NatsConnSection,
    /// Per-org overrides, keyed by org name.
    #[serde(default)]
    pub orgs: std::collections::BTreeMap<String, NatsConnSection>,
    /// Replication and retention policy for JetStream streams (`[nats.streams]`).
    #[serde(default)]
    pub streams: NatsStreamsSection,
}

/// Optional JetStream stream replication and retention overrides (`[nats.streams]`).
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(try_from = "NatsStreamsToml")]
pub struct NatsStreamsSection {
    /// Resolved stream policy applied when reconciling per-org JetStream streams.
    pub policy: StreamPolicy,
    /// Which PostgreSQL logs are copied to a stream at all.
    pub copies: StreamCopies,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct NatsStreamsToml {
    replicas: Option<std::num::NonZeroUsize>,
    tasks_max_age: Option<daimyo_types::crd::Duration>,
    workflows_max_age: Option<daimyo_types::crd::Duration>,
    audit_max_age: Option<daimyo_types::crd::Duration>,
    triggers_max_age: Option<daimyo_types::crd::Duration>,
    publish_audit: Option<bool>,
    publish_session_log: Option<bool>,
}

impl TryFrom<NatsStreamsToml> for NatsStreamsSection {
    type Error = String;

    fn try_from(raw: NatsStreamsToml) -> Result<Self, String> {
        let mut policy = StreamPolicy::default();
        if let Some(replicas) = raw.replicas {
            policy.replicas = replicas.get();
        }
        let non_zero = |field: &str,
                        dur: daimyo_types::crd::Duration|
         -> Result<std::time::Duration, String> {
            if dur.as_secs() == 0 {
                return Err(format!("nats.streams.{field} must be greater than 0s"));
            }
            Ok(dur.to_std())
        };
        if let Some(dur) = raw.tasks_max_age {
            policy.tasks_max_age = non_zero("tasksMaxAge", dur)?;
        }
        if let Some(dur) = raw.workflows_max_age {
            policy.workflows_max_age = non_zero("workflowsMaxAge", dur)?;
        }
        if let Some(dur) = raw.audit_max_age {
            policy.audit_max_age = non_zero("auditMaxAge", dur)?;
        }
        if let Some(dur) = raw.triggers_max_age {
            policy.triggers_max_age = non_zero("triggersMaxAge", dur)?;
        }
        let mut copies = StreamCopies::default();
        copies.audit = raw.publish_audit.unwrap_or(copies.audit);
        copies.session_log = raw.publish_session_log.unwrap_or(copies.session_log);
        Ok(Self { policy, copies })
    }
}

/// One NATS account's connection.
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "NatsConnToml")]
pub struct NatsConnSection {
    /// Server URL, e.g. `nats://localhost:4222` or `tls://nats.internal:4222`.
    pub url: String,
    /// How the connection authenticates; the user selects the account (§7.5).
    pub auth: NatsAuth,
    /// Optional TLS root CA and mutual-TLS client certificate/key paths.
    pub tls: NatsTls,
}

/// [`NatsConnSection`] as written: `credsFile`, or `user` plus `passwordFile`,
/// or neither (single-account dev or mTLS `verify_and_map`), plus optional
/// `caFile`, `clientCertFile`, and `clientKeyFile`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct NatsConnToml {
    url: String,
    #[serde(default)]
    creds_file: Option<PathBuf>,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    password_file: Option<PathBuf>,
    #[serde(default)]
    ca_file: Option<PathBuf>,
    #[serde(default)]
    client_cert_file: Option<PathBuf>,
    #[serde(default)]
    client_key_file: Option<PathBuf>,
}

impl TryFrom<NatsConnToml> for NatsConnSection {
    type Error = String;

    fn try_from(raw: NatsConnToml) -> Result<Self, String> {
        let auth = match (raw.creds_file, raw.user, raw.password_file) {
            (None, None, None) => NatsAuth::None,
            (Some(path), None, None) => NatsAuth::CredsFile(path),
            (None, Some(user), Some(password_file)) => NatsAuth::UserPassword {
                user,
                password_file,
            },
            (None, Some(_), None) | (None, None, Some(_)) => {
                return Err("nats `user` and `passwordFile` must be set together".to_owned());
            }
            (Some(_), _, _) => {
                return Err("nats `credsFile` excludes `user` and `passwordFile`".to_owned());
            }
        };
        if raw.client_cert_file.is_some() != raw.client_key_file.is_some() {
            return Err(
                "nats `clientCertFile` and `clientKeyFile` must be set together".to_owned(),
            );
        }
        Ok(Self {
            url: raw.url,
            auth,
            tls: NatsTls {
                ca_file: raw.ca_file,
                client_cert_file: raw.client_cert_file,
                client_key_file: raw.client_key_file,
            },
        })
    }
}

/// How task tokens are signed (P4).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SignerSection {
    /// `local` loads PEM files or generates in-memory keys; `transit` uses OpenBao.
    pub kind: SignerKind,
    /// Directory of `<org>.pem` PKCS#8 keys, for `local`.
    #[serde(default)]
    pub pem_dir: Option<PathBuf>,
    /// Orgs to generate in-memory keys for, for `local` without `pem_dir`.
    ///
    /// Empty means every org the store knows.
    #[serde(default)]
    pub orgs: Vec<String>,
    /// OpenBao address, for `transit`.
    #[serde(default)]
    pub address: Option<Url>,
    /// File holding an OpenBao token, for `transit`; excludes `kubernetes`.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    /// OpenBao Kubernetes auth, for `transit`; excludes `tokenFile` (§18.3).
    #[serde(default)]
    pub kubernetes: Option<KubernetesAuthSection>,
}

impl SignerSection {
    /// The OpenBao auth a `transit` signer uses: `tokenFile` or `kubernetes`.
    pub fn openbao_auth(&self) -> Result<OpenBaoAuthMethod, String> {
        openbao_auth("signer", self.token_file.as_ref(), self.kubernetes.as_ref())
    }
}

/// Which signer the config selects (P4).
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SignerKind {
    /// ES256 keys held as PEM files, one per org.
    Local,
    /// OpenBao Transit, key `daimyo-<org>`.
    Transit,
}

/// OpenBao Kubernetes auth (§18.3): the server logs in to
/// `v1/auth/<mount>/login` as `role` with its projected ServiceAccount token.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesAuthSection {
    /// The auth backend's mount path.
    #[serde(default = "default_kubernetes_auth_mount")]
    pub mount: String,
    /// The backend role bound to the server's ServiceAccount.
    pub role: String,
    /// The projected ServiceAccount token whose audience the role accepts.
    #[serde(default = "default_kubernetes_jwt_file")]
    pub jwt_file: PathBuf,
}

/// The default Kubernetes auth mount.
fn default_kubernetes_auth_mount() -> String {
    "kubernetes".to_owned()
}

/// Where the chart mounts the projected OpenBao ServiceAccount token.
fn default_kubernetes_jwt_file() -> PathBuf {
    "/var/run/secrets/openbao/token".into()
}

/// Exactly one of `tokenFile` / `kubernetes` in the `[section]` table.
fn openbao_auth(
    section: &str,
    token_file: Option<&PathBuf>,
    kubernetes: Option<&KubernetesAuthSection>,
) -> Result<OpenBaoAuthMethod, String> {
    match (token_file, kubernetes) {
        (Some(path), None) => Ok(OpenBaoAuthMethod::TokenFile(path.clone())),
        (None, Some(auth)) => Ok(OpenBaoAuthMethod::Kubernetes {
            mount: auth.mount.clone(),
            role: auth.role.clone(),
            jwt_file: auth.jwt_file.clone(),
        }),
        (None, None) => Err(format!(
            "{section} needs OpenBao auth: set {section}.kubernetes or {section}.tokenFile"
        )),
        (Some(_), Some(_)) => Err(format!(
            "{section}.kubernetes and {section}.tokenFile exclude each other"
        )),
    }
}

/// The LiteLLM gateway the broker mints keys from.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LiteLlmSection {
    /// Gateway base URL.
    pub upstream: Url,
    /// File holding the admin key.
    pub admin_key_file: PathBuf,
}

/// Optional server configuration for gateway-mode model grants (`[modelGateway]`).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ModelGatewaySection {
    /// Base URL of the model gateway upstream.
    pub upstream: Url,
    /// Expected `aud` claim on Daimyo task tokens sent to the gateway.
    pub audience: String,
    /// Funding domain carried in the `allowance.domain` claim.
    pub funding_domain: String,
}

impl ModelGatewaySection {
    /// Converts this section into [`daimyo_broker::ModelGatewayConfig`] after validation.
    pub fn to_broker_config(&self) -> Result<daimyo_broker::ModelGatewayConfig, String> {
        let cfg = daimyo_broker::ModelGatewayConfig {
            upstream: self.upstream.clone(),
            audience: self.audience.clone(),
            funding_domain: self.funding_domain.clone(),
        };
        cfg.validate()?;
        Ok(cfg)
    }
}

/// Where the broker reads grant secrets from (§9.1).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SecretsSection {
    /// `openbao` reads OpenBao KV v2; `static` serves a fixed map (dev only).
    pub kind: SecretsKind,
    /// OpenBao address, for `openbao`.
    #[serde(default)]
    pub address: Option<Url>,
    /// KV mount inside OpenBao, for `openbao`.
    #[serde(default = "default_secret_mount")]
    pub mount: String,
    /// File holding an OpenBao token, for `openbao`; excludes `kubernetes`.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    /// OpenBao Kubernetes auth, for `openbao`; excludes `tokenFile` (§18.3).
    #[serde(default)]
    pub kubernetes: Option<KubernetesAuthSection>,
    /// Fixed secrets for `static`, as `path -> key -> value` (dev only).
    #[serde(default)]
    pub values: std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>,
}

impl SecretsSection {
    /// The OpenBao auth an `openbao` store uses: `tokenFile` or `kubernetes`.
    pub fn openbao_auth(&self) -> Result<OpenBaoAuthMethod, String> {
        openbao_auth(
            "secrets",
            self.token_file.as_ref(),
            self.kubernetes.as_ref(),
        )
    }
}

/// Which secret store the config selects (§9.1).
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SecretsKind {
    /// OpenBao KV v2.
    Openbao,
    /// A fixed in-memory map (dev only).
    Static,
}

/// The default Git host git grants point at (§9.1, Q2).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GitSection {
    /// Base URL used when the org sets no `spec.git.baseUrl`.
    pub default_base_url: Url,
    /// Server-scoped OpenBao reference to the GitLab administrator token.
    #[serde(default)]
    pub admin_token_secret: Option<SecretRef>,
    /// Email domain of per-agent identities; absent uses `daimyo.invalid`.
    #[serde(default)]
    pub identity_email_domain: Option<String>,
}

/// Audit export recovery settings. Recovery is off until `reconcile_from` is set.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AuditExportSection {
    /// Turns recovery on: a pass at start and at 00:15 UTC reconciles from
    /// this day, and never less than the last seven days. Unset exports only
    /// the previous day, at 00:15 UTC.
    #[serde(rename = "reconcile_from")]
    pub reconcile_from: Option<NaiveDate>,
}

/// S3-compatible object storage holding archives, artifacts and audit exports (Q5).
///
/// The bucket itself comes from `Org.spec.storage.bucket`; this section only
/// carries what is the same for every org. All fields default to the dev
/// stack (`DAIMYO_TEST_S3_URL` / `minioadmin`), so the section may be omitted.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StorageSection {
    /// S3 API endpoint, e.g. `http://localhost:9000`.
    #[serde(default = "default_storage_endpoint")]
    pub endpoint: String,
    /// Access key id.
    #[serde(default = "default_storage_access_key")]
    pub access_key_id: String,
    /// Secret access key.
    #[serde(default = "default_storage_secret_key")]
    pub secret_access_key: String,
    /// Signing region.
    #[serde(default = "default_storage_region")]
    pub region: String,
}

impl Default for StorageSection {
    /// The dev-stack storage: `DAIMYO_TEST_S3_URL` / `minioadmin` / `us-east-1`.
    fn default() -> Self {
        Self {
            endpoint: default_storage_endpoint(),
            access_key_id: default_storage_access_key(),
            secret_access_key: default_storage_secret_key(),
            region: default_storage_region(),
        }
    }
}

/// OpenTelemetry OTLP export (§15.4).
///
/// When `endpoint` is set, the server installs an OTLP/HTTP exporter and a
/// root span per task; when absent, tracing stays local-only. The section may
/// be omitted entirely.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OtelSection {
    /// OTLP/HTTP endpoint, e.g. `http://otel-collector:4318/v1/traces`.
    #[serde(default)]
    pub endpoint: Option<String>,
}

/// The default S3 endpoint: `DAIMYO_TEST_S3_URL`, else the dev stack.
fn default_storage_endpoint() -> String {
    std::env::var("DAIMYO_TEST_S3_URL").unwrap_or_else(|_| "http://localhost:9000".to_owned())
}

/// The default S3 access key: `AWS_ACCESS_KEY_ID`, else the dev stack's.
fn default_storage_access_key() -> String {
    std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_else(|_| "minioadmin".to_owned())
}

/// The default S3 secret key: `AWS_SECRET_ACCESS_KEY`, else the dev stack's.
fn default_storage_secret_key() -> String {
    std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_else(|_| "minioadmin".to_owned())
}

/// The default S3 region: `AWS_DEFAULT_REGION`, else `us-east-1`.
fn default_storage_region() -> String {
    std::env::var("AWS_DEFAULT_REGION").unwrap_or_else(|_| "us-east-1".to_owned())
}

/// The default metrics listener: cluster-internal port 9090 (Q7).
fn default_metrics_listen() -> String {
    "0.0.0.0:9090".to_owned()
}

/// The default OpenBao KV mount.
fn default_secret_mount() -> String {
    "secret".to_owned()
}

/// Where task pods come from.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LauncherSection {
    /// `fake` runs an in-process echo agent; `kata` creates pods (§8.3).
    pub kind: LauncherKind,
    /// `runtimeClassName` for task pods.
    #[serde(default = "default_runtime_class")]
    pub runtime_class: String,
    /// `priorityClassName` for every agent pod (tasks, sessions, script
    /// runners). Empty leaves the field unset, so pods take the cluster
    /// default priority and can be preempted by higher-priority work.
    #[serde(default)]
    pub priority_class: String,
    /// Image of the `daimyo-sidecar` native sidecar.
    pub sidecar_image: String,
    /// `imagePullSecrets` set on every task pod (private registries).
    #[serde(default)]
    pub image_pull_secrets: Vec<String>,
    /// Seconds a session workspace snapshot may run in the sidecar before
    /// it is abandoned and the pod torn down anyway (§11a.2).
    #[serde(default = "default_snapshot_timeout_secs")]
    pub snapshot_timeout_secs: u64,
    /// How Pod session `/workspace` volumes are backed (`emptyDir` by default,
    /// or persistent thin block `pvc` with CSI `VolumeSnapshot` compaction).
    #[serde(default)]
    pub workspace: WorkspaceSection,
}

/// Backing storage for Pod session `/workspace` volumes (`[launcher.workspace]`).
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct WorkspaceSection {
    /// `emptyDir` (default) or `pvc`.
    pub kind: WorkspaceKind,
    /// Kubernetes `StorageClass` name for session PVCs (e.g. `"ceph-rbd"`).
    pub storage_class: String,
    /// CSI `VolumeSnapshotClass` name for turn checkpoints and compaction.
    pub snapshot_class: String,
    /// Minimum virtual size requested per PVC (default `"20Gi"`).
    pub default_size: String,
    /// Seconds a cold session keeps its PVC warm before compacting to a
    /// `VolumeSnapshot` (default `86400`, 24 h).
    pub pvc_grace_secs: u64,
    /// Seconds between compaction sweeps (default `300`, 5 m).
    pub compaction_interval_secs: u64,
}

impl Default for WorkspaceSection {
    fn default() -> Self {
        Self {
            kind: WorkspaceKind::EmptyDir,
            storage_class: String::new(),
            snapshot_class: String::new(),
            default_size: "20Gi".to_owned(),
            pvc_grace_secs: 86_400,
            compaction_interval_secs: 300,
        }
    }
}

impl WorkspaceSection {
    /// Converts this operator section into [`daimyo_engine::WorkspacePvcConfig`],
    /// returning `None` when `kind` is `emptyDir`.
    pub fn to_engine_config(&self) -> Option<daimyo_engine::WorkspacePvcConfig> {
        match self.kind {
            WorkspaceKind::EmptyDir => None,
            WorkspaceKind::Pvc => Some(daimyo_engine::WorkspacePvcConfig {
                storage_class: self.storage_class.trim().to_owned(),
                snapshot_class: self.snapshot_class.trim().to_owned(),
                default_size: if self.default_size.trim().is_empty() {
                    "20Gi".to_owned()
                } else {
                    self.default_size.trim().to_owned()
                },
                pvc_grace: std::time::Duration::from_secs(self.pvc_grace_secs),
                compaction_interval: std::time::Duration::from_secs(
                    self.compaction_interval_secs.max(1),
                ),
            }),
        }
    }
}

/// Which backing volume Pod sessions use for `/workspace`.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum WorkspaceKind {
    /// Ephemeral `emptyDir` + S3 workspace snapshots (default).
    #[default]
    EmptyDir,
    /// Persistent block `PersistentVolumeClaim` + CSI `VolumeSnapshot`.
    Pvc,
}

/// Always-on static Nix configuration for Kata task and session pods, and for
/// sandbox pods whose `SandboxClass` sets `nix: true`.
///
/// When `image` is set (non-empty), every pod-backed task/session pod receives
/// an `install-nix` init container, a writable `/nix` emptyDir outside
/// `/workspace`, `/etc/nix/nix.conf`, and `/opt/daimyo/nix/bin` on `PATH`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct NixSection {
    /// OCI image carrying the static `nix` binary, CA certs, and `/install-nix`.
    pub image: Option<String>,
    /// Binary cache URLs written to `substituters` in `/etc/nix/nix.conf`.
    pub substituters: Vec<String>,
    /// Public keys written to `trusted-public-keys` in `/etc/nix/nix.conf`.
    pub trusted_public_keys: Vec<String>,
    /// Kubernetes quantity (`sizeLimit`) for the pod's `/nix` emptyDir.
    #[serde(default = "default_nix_store_size_limit")]
    pub store_size_limit: String,
}

impl Default for NixSection {
    fn default() -> Self {
        Self {
            image: None,
            substituters: Vec::new(),
            trusted_public_keys: Vec::new(),
            store_size_limit: default_nix_store_size_limit(),
        }
    }
}

impl NixSection {
    /// Converts this section into [`daimyo_launcher::NixConfig`], returning
    /// `None` when `image` is unset or empty.
    pub fn to_launcher_config(&self) -> Option<daimyo_launcher::NixConfig> {
        let image = self
            .image
            .as_deref()
            .map(str::trim)
            .filter(|image| !image.is_empty())?
            .to_owned();
        let store_size_limit = if self.store_size_limit.trim().is_empty() {
            default_nix_store_size_limit()
        } else {
            self.store_size_limit.trim().to_owned()
        };
        Some(daimyo_launcher::NixConfig {
            image,
            substituters: self.substituters.clone(),
            trusted_public_keys: self.trusted_public_keys.clone(),
            store_size_limit,
        })
    }
}

fn default_nix_store_size_limit() -> String {
    daimyo_launcher::DEFAULT_NIX_STORE_SIZE_LIMIT.to_owned()
}

/// How sandbox pods are placed (§10.1).
///
/// Every field falls back to the launcher's value when absent, so existing
/// configs without a `[sandbox]` section keep working unchanged.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SandboxSection {
    /// `runtimeClassName` for sandbox pods; the launcher's when absent.
    #[serde(default)]
    pub runtime_class: Option<String>,
    /// `priorityClassName` for sandbox pods; the launcher's when absent.
    #[serde(default)]
    pub priority_class: Option<String>,
    /// `imagePullPolicy` for the class image; `IfNotPresent` when absent.
    #[serde(default)]
    pub image_pull_policy: Option<String>,
    /// `imagePullSecrets` for sandbox pods; the launcher's when absent.
    #[serde(default)]
    pub image_pull_secrets: Option<Vec<String>>,
    /// Operator warm-pool mappings (`[sandbox.warmPools."<org>/<class>"]` or
    /// `[sandbox.warmPools."*/<class>"]`) backed by `agent-sandbox`.
    #[serde(default)]
    pub warm_pools: BTreeMap<String, SandboxWarmPoolSection>,
    /// Seconds a sandbox launch waits for its pod to run when no image is
    /// pulling; 120 when absent.
    #[serde(default)]
    pub ready_timeout_secs: Option<u64>,
    /// Seconds, from the same start, a launch waits while the pod's image is
    /// still pulling; 600 when absent, never below `readyTimeoutSecs`.
    #[serde(default)]
    pub image_pull_timeout_secs: Option<u64>,
    /// The `/v1/git/` proxy for git inside sandboxes (§10.3). Off when
    /// absent: sandbox execs then get no git credential at all.
    #[serde(default)]
    pub git_proxy: Option<SandboxGitProxySection>,
    /// The image holding the static `/daimyo-exec` that swarm pods
    /// install (the sidecar image carries it); the launcher's sidecar image
    /// when absent.
    #[serde(default)]
    pub exec_image: Option<String>,
}

/// `[sandbox.gitProxy]`: serve `/v1/git/` on its own listener and hand every
/// workload's sandbox exec an exec-scoped token for it (§10.3).
///
/// The git listener serves the proxy and nothing else, so a cluster can let
/// sandboxes reach it while denying them the API. Sandboxes reach it at
/// `baseUrl`; their network policy must allow egress to that port, which is
/// a cluster change, not a setting here.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SandboxGitProxySection {
    /// Whether the proxy is served and tokens are minted.
    #[serde(default)]
    pub enabled: bool,
    /// The URL sandboxes reach the proxy at, ending in `/v1/git/`; absent
    /// means `http://<publicBaseUrl host>:<listen port>/v1/git/`. The chart
    /// sets the in-cluster Service.
    #[serde(default)]
    pub base_url: Option<Url>,
    /// The git listener's socket address; absent means
    /// [`DEFAULT_GIT_LISTEN`].
    #[serde(default)]
    pub listen: Option<String>,
    /// Extra PEM CA bundle trusted for git upstreams beside the system roots.
    #[serde(default)]
    pub ca_file: Option<std::path::PathBuf>,
    /// Which execs get a token: `all` sandbox execs of workloads (the
    /// default), or only swarm sandbox member calls (`swarm-sandbox`).
    #[serde(default)]
    pub scope: GitProxyScope,
}

/// Where the git listener binds without `[sandbox.gitProxy] listen`.
pub const DEFAULT_GIT_LISTEN: &str = "0.0.0.0:8082";

impl SandboxGitProxySection {
    /// The git listener's socket address.
    pub fn listen(&self) -> &str {
        self.listen.as_deref().unwrap_or(DEFAULT_GIT_LISTEN)
    }
}

/// The execs `[sandbox.gitProxy]` mints tokens for.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum GitProxyScope {
    /// Every workload sandbox exec and every member call.
    #[default]
    All,
    /// Swarm sandbox member calls only.
    #[serde(rename = "swarm-sandbox")]
    SwarmSandbox,
}

/// One warm-pool entry under `[sandbox.warmPools]`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SandboxWarmPoolSection {
    /// Name of the `SandboxTemplate` in `<org>-tasks`.
    pub template: String,
    /// Optional `SandboxWarmPool` name (`SandboxClaim.spec.warmpool`).
    #[serde(default)]
    pub warmpool: Option<String>,
}

/// Built-in images (§6.3, M7 Y5; §11.5).
///
/// `[harness.images]` maps each harness kind (`claude-code`, `omp`,
/// `molecule`) to its image pinned to a digest; for `molecule` the entry is
/// the `molecule-agent` component's digest (SPEC-0003 D-M4). A harness agent
/// whose kind has no entry compiles only when it pins its own
/// `harness.image` (`HarnessImageMissing` when neither exists). The key
/// `workflow-runner` pins the built-in runner that executes script
/// workflows (§11.5).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HarnessSection {
    /// Image per key, `name@sha256:<hex>`: a harness kind or `workflow-runner`.
    #[serde(default, deserialize_with = "deserialize_images")]
    pub images: BTreeMap<String, String>,
    /// Cluster-wide concurrency caps per harness kind (e.g. `agy = 4`).
    /// Defaults to `agy = 4` so subscription-backed CLI harnesses overflow
    /// cleanly to Molecule fallback agents across all orgs and swarms.
    #[serde(
        default = "daimyo_engine::default_harness_max_concurrent",
        deserialize_with = "deserialize_max_concurrent"
    )]
    pub max_concurrent: BTreeMap<String, u32>,
}

impl Default for HarnessSection {
    fn default() -> Self {
        Self {
            images: BTreeMap::new(),
            max_concurrent: daimyo_engine::default_harness_max_concurrent(),
        }
    }
}

impl HarnessSection {
    /// The harness images by kind (§6.3).
    pub fn harness_images(&self) -> HarnessImages {
        HarnessKind::ALL
            .into_iter()
            .filter_map(|kind| Some((kind, self.images.get(kind.as_str())?.clone())))
            .collect()
    }

    /// The built-in runner's image (§11.5), when configured.
    pub fn runner_image(&self) -> Option<String> {
        self.images.get(RUNNER_AGENT).cloned()
    }
}

/// Accepts only a harness kind or the built-in runner as an image key.
fn deserialize_images<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let images = BTreeMap::<String, String>::deserialize(deserializer)?;
    for key in images.keys() {
        let known = key == RUNNER_AGENT || HarnessKind::ALL.iter().any(|kind| kind.as_str() == key);
        if !known {
            return Err(serde::de::Error::custom(format!(
                "unknown image key {key:?}: want a harness kind or {RUNNER_AGENT}"
            )));
        }
    }
    Ok(images)
}

/// Accepts only known harness kinds with a positive concurrency cap.
fn deserialize_max_concurrent<'de, D>(deserializer: D) -> Result<BTreeMap<String, u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let caps = BTreeMap::<String, u32>::deserialize(deserializer)?;
    for (key, limit) in &caps {
        let known = HarnessKind::ALL.iter().any(|kind| kind.as_str() == key);
        if !known {
            return Err(serde::de::Error::custom(format!(
                "unknown harness.maxConcurrent key {key:?}: want a harness kind"
            )));
        }
        if *limit == 0 {
            return Err(serde::de::Error::custom(format!(
                "harness.maxConcurrent.{key} must be >= 1"
            )));
        }
    }
    Ok(caps)
}

/// The molecule runner pool (SPEC-0003 §13).
///
/// Absent `[molecule]` means no pool: a launch whose runtime is `molecule`
/// is refused. The token file is read at startup; a missing or empty file
/// is a usage error.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MoleculeSection {
    /// Host name resolving to every runner pod (a headless Service, so DNS
    /// answers one address per ready runner); `127.0.0.1` in dev.
    pub runners: String,
    /// The runner API port.
    #[serde(default = "default_molecule_port")]
    pub port: u16,
    /// File holding the bearer token the runners require (contents trimmed).
    pub token_file: PathBuf,
}

impl MoleculeSection {
    /// The pool client this section describes, reading the bearer token
    /// from `token_file`.
    ///
    /// # Errors
    ///
    /// A missing, unreadable or empty token file is a usage error naming
    /// `molecule.tokenFile`.
    pub fn client(&self) -> Result<daimyo_launcher::MoleculeRunners, String> {
        let token = std::fs::read_to_string(&self.token_file)
            .map_err(|source| {
                format!(
                    "molecule.tokenFile {} could not be read: {source}",
                    self.token_file.display()
                )
            })?
            .trim()
            .to_owned();
        if token.is_empty() {
            return Err(format!(
                "molecule.tokenFile {} is empty",
                self.token_file.display()
            ));
        }
        Ok(daimyo_launcher::MoleculeRunners::new(
            self.runners.clone(),
            self.port,
            token,
        ))
    }
}

/// The runner API's default port (SPEC-0003 §13).
fn default_molecule_port() -> u16 {
    8090
}

/// Tool permission policies (§9.4).
///
/// `[toolPolicies] approvalTimeoutSecs` is how long an `ask` approval stays
/// open before it denies while the task keeps running.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ToolPoliciesSection {
    /// Seconds an unresolved tool approval waits before denying (§9.4).
    #[serde(default = "default_tool_approval_timeout_secs")]
    pub approval_timeout_secs: u32,
}

impl Default for ToolPoliciesSection {
    fn default() -> Self {
        Self {
            approval_timeout_secs: default_tool_approval_timeout_secs(),
        }
    }
}

/// The default tool-approval timeout (§9.4).
fn default_tool_approval_timeout_secs() -> u32 {
    daimyo_types::tool_policy::DEFAULT_APPROVAL_TIMEOUT_SECS
}

/// Memory store indexing and dreams (§11c.3).
///
/// `[memory]` names the embedding alias the indexer uses, how often it runs,
/// the built-in dreamer's model and budget, and the mount size cap. Every
/// field defaults to the engine's [`EngineConfig`] value, so the section may
/// be omitted.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MemorySection {
    /// The LiteLLM model alias memory documents are embedded with (§11c.3).
    #[serde(default = "default_embedding_model")]
    pub embedding_model: String,
    /// Text put before a recall question when it is embedded (§11c.3): the
    /// instruction an embedding model trained with one expects on the
    /// question's side, with whatever separator the model wants at its end.
    /// Empty, the default, embeds the question bare.
    #[serde(default)]
    pub embedding_query_prefix: String,
    /// The LiteLLM rerank alias recall orders its candidates with (§11c.3).
    /// Empty, the default, keeps the fused order of the two passes.
    #[serde(default)]
    pub rerank_model: String,
    /// How often the memory indexer looks for documents to index, in seconds.
    #[serde(default = "default_index_interval_secs")]
    pub index_interval_secs: u64,
    /// The LiteLLM model alias the built-in dreamer consolidates stores on
    /// (§11c.3). Empty, the default, leaves the built-in dreamer unconfigured:
    /// a dream that names no `agent` is refused.
    #[serde(default)]
    pub dreamer_model: String,
    /// The dollar budget of the built-in dreamer's model grant (§11c.3).
    #[serde(default = "default_dreamer_budget_usd")]
    pub dreamer_budget_usd: f64,
    /// The claude-code harness image the built-in dreamer and checker run,
    /// pinned by digest (§11c.3). Empty, the default, takes
    /// `[harness.images].claude-code`; set, the memory agents move to a
    /// harness build without every other claude-code agent moving with them.
    #[serde(default)]
    pub dreamer_image: String,
    /// The LiteLLM model alias the built-in observer notes conversations on
    /// (§11c.3). Empty, the default, leaves observation off.
    #[serde(default)]
    pub observer_model: String,
    /// The dollar budget of the built-in observer's model grant (§11c.3).
    #[serde(default = "default_observer_budget_usd")]
    pub observer_budget_usd: f64,
    /// The largest total of documents one mount fetches into `/memory` (§17).
    #[serde(default = "default_max_mount_bytes")]
    pub max_mount_bytes: i64,
    /// The upkeep settings a store takes for what it does not set itself
    /// (§11c.3): `[memory.upkeep] dream`, `dreamAt`, `timezone`.
    #[serde(default)]
    pub upkeep: daimyo_types::memory::Upkeep,
    /// How often the upkeep loop looks for what is due, in seconds.
    #[serde(default = "default_upkeep_interval_secs")]
    pub upkeep_interval_secs: u64,
}

impl Default for MemorySection {
    fn default() -> Self {
        Self {
            embedding_model: default_embedding_model(),
            embedding_query_prefix: String::new(),
            rerank_model: String::new(),
            index_interval_secs: default_index_interval_secs(),
            dreamer_model: String::new(),
            dreamer_budget_usd: default_dreamer_budget_usd(),
            dreamer_image: String::new(),
            observer_model: String::new(),
            observer_budget_usd: default_observer_budget_usd(),
            max_mount_bytes: default_max_mount_bytes(),
            upkeep: daimyo_types::memory::Upkeep::default(),
            upkeep_interval_secs: default_upkeep_interval_secs(),
        }
    }
}

/// The engine's default embedding alias (§11c.3).
fn default_embedding_model() -> String {
    EngineConfig::default().memory_embedding_model
}

/// The engine's default indexer interval, in seconds.
fn default_index_interval_secs() -> u64 {
    EngineConfig::default().memory_index_interval.as_secs()
}

/// The engine's default dreamer budget, in dollars.
fn default_dreamer_budget_usd() -> f64 {
    EngineConfig::default().memory_dreamer_budget_usd
}

/// The engine's default observer budget, in dollars.
fn default_observer_budget_usd() -> f64 {
    EngineConfig::default().memory_observer_budget_usd
}

/// The engine's default mount size cap.
fn default_max_mount_bytes() -> i64 {
    EngineConfig::default().memory_max_mount_bytes
}

/// The engine's default upkeep interval, in seconds.
fn default_upkeep_interval_secs() -> u64 {
    EngineConfig::default().memory_upkeep_interval.as_secs()
}

/// Pluggable search backend selection (`[search]`).
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SearchSection {
    /// `"postgres"` (default) or `"delphi"`.
    pub backend: daimyo_engine::SearchBackendKind,
    /// Delphi connection and policy settings (`[search.delphi]`).
    pub delphi: DelphiSection,
}

/// Delphi client settings (`[search.delphi]`).
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct DelphiSection {
    /// Base URL of the Delphi HTTP service.
    pub url: Option<String>,
    /// Path to a projected Kubernetes ServiceAccount JWT (cached 60s).
    pub token_file: Option<PathBuf>,
    /// Optional static bearer token (local development / tests).
    pub token: Option<String>,
    /// Default `egress_allowed` policy for provisioned collections.
    pub egress_allowed: bool,
    /// Org names allowed to enable `egress_allowed: true` even when the global
    /// default is `false` (e.g. `["personal"]`).
    pub egress_orgs: Vec<String>,
    /// Prefix for Delphi collections (`<prefix><org>.memory` / `.recall`).
    #[serde(default = "default_delphi_collection_prefix")]
    pub collection_prefix: String,
    /// Request timeout in milliseconds (default `10000`).
    #[serde(default = "default_delphi_timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for DelphiSection {
    fn default() -> Self {
        Self {
            url: None,
            token_file: None,
            token: None,
            egress_allowed: false,
            egress_orgs: Vec::new(),
            collection_prefix: default_delphi_collection_prefix(),
            timeout_ms: default_delphi_timeout_ms(),
        }
    }
}

fn default_delphi_collection_prefix() -> String {
    daimyo_engine::DEFAULT_DELPHI_COLLECTION_PREFIX.to_owned()
}

fn default_delphi_timeout_ms() -> u64 {
    daimyo_engine::DEFAULT_DELPHI_TIMEOUT_MS
}

impl SearchSection {
    /// Resolves TOML settings overlaid with `DAIMYO_SEARCH_*` / `DAIMYO_DELPHI_*`
    /// environment variables and validates the resulting [`daimyo_engine::SearchConfig`].
    pub fn resolve_with_env(&self) -> Result<daimyo_engine::SearchConfig, String> {
        self.resolve_with_lookup(|key| std::env::var(key).ok())
    }

    /// Resolves TOML settings overlaid with a custom env lookup (for tests).
    pub fn resolve_with_lookup<F>(&self, lookup: F) -> Result<daimyo_engine::SearchConfig, String>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg = daimyo_engine::SearchConfig {
            backend: self.backend,
            delphi: daimyo_engine::DelphiConfig {
                url: self
                    .delphi
                    .url
                    .clone()
                    .unwrap_or_default()
                    .trim()
                    .to_owned(),
                token_file: self.delphi.token_file.clone(),
                token: self.delphi.token.clone(),
                egress_allowed: self.delphi.egress_allowed,
                egress_orgs: self.delphi.egress_orgs.clone(),
                collection_prefix: self.delphi.collection_prefix.clone(),
                timeout: std::time::Duration::from_millis(self.delphi.timeout_ms),
            },
        };
        cfg.apply_env_lookup(lookup)?;
        cfg.validate()?;
        Ok(cfg)
    }
}

/// Which launcher the config selects.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LauncherKind {
    /// An in-process echo agent, for development and tests.
    Fake,
    /// Kubernetes pods with a Kata runtime class (§8.3).
    Kata,
}

/// Which roles a process serves.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RolesSection {
    /// Serve the HTTP API.
    #[serde(default = "default_true")]
    pub api: bool,
    /// Supervise tasks.
    #[serde(default = "default_true")]
    pub engine: bool,
    /// Mirror the CRDs and compile revisions.
    #[serde(default = "default_true")]
    pub controller: bool,
    /// Publish the outbox to JetStream.
    #[serde(default = "default_true")]
    pub outbox: bool,
}

/// The config controller (§6.1, §18).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ControllerSection {
    /// Install grant-derived Cilium policies in the task namespaces.
    #[serde(default)]
    pub grant_egress: bool,
    /// Trusted installation assertion, never set by an agent.
    #[serde(default)]
    pub egress_enforcement_confirmed: bool,
    /// This install's instance name. The controller reconciles only CRs
    /// labelled `daimyo.shdr.ch/instance: <instance>`, so several installs
    /// can share one cluster's CRDs (§18). The chart sets its fullname.
    #[serde(default = "default_instance")]
    pub instance: String,
}

impl Default for ControllerSection {
    fn default() -> Self {
        Self {
            instance: default_instance(),
            grant_egress: false,
            egress_enforcement_confirmed: false,
        }
    }
}

/// The controller instance when the config names none.
fn default_instance() -> String {
    daimyo_config::DEFAULT_INSTANCE.to_owned()
}

/// The default listen address.
fn default_listen() -> String {
    "127.0.0.1:8080".to_owned()
}

/// The default `runtimeClassName` (§8.3).
fn default_runtime_class() -> String {
    "kata".to_owned()
}

/// Task and workflow-runner deadline defaults and ceilings (§17).
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct DeadlinesSection {
    /// Default deadline when neither the request nor the operation sets one
    /// (default: `1h`).
    pub default: Option<daimyo_types::crd::Duration>,
    /// Maximum deadline any task or built-in workflow-runner job may use
    /// (default: `8h`).
    pub max: Option<daimyo_types::crd::Duration>,
}

impl DeadlinesSection {
    /// Resolves `(deadline_default, deadline_max)` against [`EngineConfig::default`],
    /// rejecting zero durations or `default > max`.
    pub fn resolve(&self) -> Result<(std::time::Duration, std::time::Duration), String> {
        let engine = EngineConfig::default();
        let max = match self.max {
            Some(d) if d.as_secs() == 0 => {
                return Err("deadlines.max must be greater than 0s".to_owned());
            }
            Some(d) => d.to_std(),
            None => engine.deadline_max,
        };
        let default = match self.default {
            Some(d) if d.as_secs() == 0 => {
                return Err("deadlines.default must be greater than 0s".to_owned());
            }
            Some(d) => {
                let dur = d.to_std();
                if dur > max {
                    return Err(format!(
                        "deadlines.default ({d}) cannot exceed deadlines.max ({})",
                        daimyo_types::crd::Duration::from_secs(max.as_secs())
                    ));
                }
                dur
            }
            None => engine.deadline_default.min(max),
        };
        Ok((default, max))
    }
}

/// The default session snapshot timeout, in seconds (§11a.2).
fn default_snapshot_timeout_secs() -> u64 {
    120
}

/// `serde`'s way of spelling `true` as a default.
fn default_true() -> bool {
    true
}

impl Config {
    /// Reads and parses the config file at `path`.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or does not match the
    /// schema.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        toml::from_str(&text).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })
    }

    /// The roles a process serves, resolved from the config file.
    pub fn roles(&self) -> Roles {
        Roles {
            api: self.roles.api,
            engine: self.roles.engine,
            controller: self.roles.controller,
            outbox: self.roles.outbox,
        }
    }

    /// The `Host` values `/mcp` accepts beyond the public base URL host and
    /// loopback (§14.3): every DNS form of the in-cluster Service named by
    /// `apiUpstream`, then `mcpAllowedHosts`.
    pub fn mcp_hosts(&self) -> Vec<String> {
        let mut hosts = Vec::new();
        if let Some(host) = self.api_upstream.host_str() {
            let labels: Vec<&str> = host.split('.').collect();
            match labels.as_slice() {
                [name, namespace, "svc"] | [name, namespace, "svc", "cluster", "local"] => {
                    hosts.extend([
                        (*name).to_owned(),
                        format!("{name}.{namespace}"),
                        format!("{name}.{namespace}.svc"),
                        format!("{name}.{namespace}.svc.cluster.local"),
                    ]);
                }
                _ => hosts.push(host.to_owned()),
            }
        }
        hosts.extend(self.mcp_allowed_hosts.iter().cloned());
        hosts
    }
}

/// Why a config file could not be loaded.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The file could not be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The path that was attempted.
        path: PathBuf,
        /// The underlying I/O error.
        source: std::io::Error,
    },
    /// The file is not valid TOML matching the schema.
    #[error("cannot parse {path}: {source}")]
    Parse {
        /// The path that was attempted.
        path: PathBuf,
        /// The underlying TOML error.
        source: toml::de::Error,
    },
}

/// The roles one server process serves.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Roles {
    /// Serve the HTTP API.
    pub api: bool,
    /// Supervise tasks.
    pub engine: bool,
    /// Mirror CRDs and compile revisions.
    pub controller: bool,
    /// Publish the outbox.
    pub outbox: bool,
}

impl Roles {
    /// Parses a comma-separated role list, e.g. `api,engine`.
    ///
    /// # Errors
    ///
    /// Returns an error when a name is not a known role.
    pub fn parse_list(list: &str) -> Result<Self, String> {
        let mut roles = Self::default();
        for name in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            match name {
                "api" => roles.api = true,
                "engine" => roles.engine = true,
                "controller" => roles.controller = true,
                "outbox" => roles.outbox = true,
                // Migrate-only: apply pending migrations and exit. The Helm
                // migrate Job relies on this, so it is a valid selection.
                "none" => {}
                other => return Err(format!("unknown role {other:?}")),
            }
        }
        Ok(roles)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadlines_defaults_overrides_and_validation() {
        let defaults: DeadlinesSection = toml::from_str("").unwrap();
        let (def, max) = defaults.resolve().unwrap();
        assert_eq!(def, EngineConfig::default().deadline_default);
        assert_eq!(max, EngineConfig::default().deadline_max);

        let extended: DeadlinesSection = toml::from_str("default = '2h'\nmax = '24h'").unwrap();
        let (def, max) = extended.resolve().unwrap();
        assert_eq!(def, std::time::Duration::from_secs(2 * 3600));
        assert_eq!(max, std::time::Duration::from_secs(24 * 3600));

        let tight: DeadlinesSection = toml::from_str("max = '30m'").unwrap();
        let (def, max) = tight.resolve().unwrap();
        assert_eq!(def, std::time::Duration::from_secs(30 * 60));
        assert_eq!(max, std::time::Duration::from_secs(30 * 60));

        let invalid: DeadlinesSection = toml::from_str("default = '10h'\nmax = '8h'").unwrap();
        assert!(invalid.resolve().is_err());

        let zero_max: DeadlinesSection = toml::from_str("max = '0s'").unwrap();
        assert!(zero_max.resolve().is_err());

        let zero_def: DeadlinesSection = toml::from_str("default = '0s'").unwrap();
        assert!(zero_def.resolve().is_err());
    }

    #[test]
    fn kubernetes_defaults_and_overrides() {
        let defaults: KubernetesSection = toml::from_str("").unwrap();
        assert_eq!(
            defaults.api_server.as_str(),
            "https://kubernetes.default.svc/"
        );
        assert_eq!(
            defaults.ca_file,
            PathBuf::from("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
        );
        let custom: KubernetesSection =
            toml::from_str("apiServer = 'https://cluster.example'\ncaFile = '/etc/cluster-ca.pem'")
                .unwrap();
        assert_eq!(custom.api_server.as_str(), "https://cluster.example/");
        assert_eq!(custom.ca_file, PathBuf::from("/etc/cluster-ca.pem"));
    }

    #[test]
    fn git_admin_identity_settings_are_optional() {
        let legacy: GitSection =
            toml::from_str("defaultBaseUrl = 'https://gitlab.example'").unwrap();
        assert_eq!(legacy.default_base_url.as_str(), "https://gitlab.example/");
        assert!(legacy.admin_token_secret.is_none());
        assert!(legacy.identity_email_domain.is_none());
        let configured: GitSection = toml::from_str(
            "defaultBaseUrl = 'https://gitlab.example'\nidentityEmailDomain = 'bots.example'\n[adminTokenSecret]\npath = 'kv/daimyo/gitlab-admin'\nkey = 'token'",
        ).unwrap();
        assert_eq!(
            configured.identity_email_domain.as_deref(),
            Some("bots.example")
        );
        let secret = configured.admin_token_secret.unwrap();
        assert_eq!(secret.path, "kv/daimyo/gitlab-admin");
        assert_eq!(secret.key, "token");
    }

    #[test]
    fn the_git_proxy_is_off_unless_enabled_and_defaults_its_base() {
        let none: SandboxSection = toml::from_str("").unwrap();
        assert!(none.git_proxy.is_none());
        let on: SandboxSection = toml::from_str("[gitProxy]\nenabled = true").unwrap();
        let section = on.git_proxy.unwrap();
        assert!(section.enabled && section.base_url.is_none() && section.ca_file.is_none());
        let custom: SandboxSection = toml::from_str(
            "[gitProxy]\nenabled = true\nbaseUrl = 'http://daimyo.daimyo.svc:8080/v1/git/'",
        )
        .unwrap();
        assert_eq!(
            custom.git_proxy.unwrap().base_url.unwrap().as_str(),
            "http://daimyo.daimyo.svc:8080/v1/git/"
        );
        assert!(toml::from_str::<SandboxSection>("[gitProxy]\nenable = true").is_err());
        let members: SandboxSection =
            toml::from_str("[gitProxy]\nenabled = true\nscope = 'swarm-sandbox'").unwrap();
        assert_eq!(
            members.git_proxy.unwrap().scope,
            GitProxyScope::SwarmSandbox
        );
        assert!(toml::from_str::<SandboxSection>("[gitProxy]\nscope = 'some'").is_err());
    }

    /// The dev config plus the `[launcher]` section `scripts/dev-native.sh` supplies.
    fn dev(extra: &str) -> Result<Config, toml::de::Error> {
        let dev = include_str!("../../../deploy/dev/daimyo.toml");
        toml::from_str(&format!(
            "{dev}\n[launcher]\nkind = \"fake\"\nsidecarImage = \"sidecar\"\n{extra}"
        ))
    }

    #[test]
    fn agent_call_limits_default_and_override() {
        let limits = dev("").unwrap().agent_calls;
        assert_eq!((limits.concurrent, limits.total), (4, 16));
        let limits = dev("[agentCalls]\nconcurrent = 2\ntotal = 7\n")
            .unwrap()
            .agent_calls;
        assert_eq!((limits.concurrent, limits.total), (2, 7));
        assert!(dev("[agentCalls]\nunknown = 1\n").is_err());
        assert!(dev("[agentCalls]\nconcurrent = -1\n").is_err());
    }

    #[test]
    fn polling_backstop_defaults_and_overrides() {
        assert_eq!(dev("").unwrap().polling.backstop().as_millis(), 5_000);
        assert_eq!(
            dev("[polling]\nbackstopMs = 60000\n")
                .unwrap()
                .polling
                .backstop()
                .as_secs(),
            60
        );
        assert!(dev("[polling]\nbackstopMs = 0\n").is_err());
    }

    #[test]
    fn harness_images_default_to_none() {
        let config = dev("").unwrap();
        assert!(config.harness.images.is_empty());
    }

    #[test]
    fn harness_images_are_keyed_by_kind() {
        let config = dev(&format!(
            "[harness.images]\nclaude-code = \"registry.example/daimyo-harness-claude-code@sha256:{}\"\n",
            "a".repeat(64)
        ))
        .unwrap();
        assert_eq!(
            config.harness.harness_images()[&HarnessKind::ClaudeCode],
            format!(
                "registry.example/daimyo-harness-claude-code@sha256:{}",
                "a".repeat(64)
            )
        );
        assert!(
            dev("[harness.images]\ncursor = \"x\"\n").is_err(),
            "unknown kinds are rejected"
        );
    }

    #[test]
    fn the_molecule_section_is_optional_and_defaults_its_port() {
        assert!(dev("").unwrap().molecule.is_none());
        let config = dev(
            "[molecule]\nrunners = \"daimyo-molecule.daimyo-system.svc.cluster.local\"\ntokenFile = \"/var/run/daimyo/molecule/token\"\n",
        )
        .unwrap();
        let molecule = config.molecule.unwrap();
        assert_eq!(
            molecule.runners,
            "daimyo-molecule.daimyo-system.svc.cluster.local"
        );
        assert_eq!(molecule.port, 8090, "the port defaults");
        assert_eq!(
            molecule.token_file,
            PathBuf::from("/var/run/daimyo/molecule/token")
        );
    }

    #[test]
    fn the_molecule_section_refuses_unknown_keys() {
        assert!(dev("[molecule]\nrunners = \"x\"\ntokenFile = \"/t\"\nreplicas = 3\n").is_err());
    }

    #[test]
    fn the_molecule_token_file_must_exist_and_not_be_empty() {
        let dir = std::env::temp_dir().join(format!("daimyo-molecule-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let missing: MoleculeSection = toml::from_str(&format!(
            "runners = \"127.0.0.1\"\ntokenFile = {:?}\n",
            dir.join("absent")
        ))
        .unwrap();
        let error = missing.client().err().unwrap();
        assert!(error.contains("molecule.tokenFile"), "{error}");

        let empty = dir.join("empty");
        std::fs::write(&empty, "  \n").unwrap();
        let section: MoleculeSection = toml::from_str(&format!(
            "runners = \"127.0.0.1\"\ntokenFile = {:?}\n",
            empty
        ))
        .unwrap();
        let error = section.client().err().unwrap();
        assert!(error.contains("empty"), "{error}");

        let token = dir.join("token");
        std::fs::write(&token, "runner-token\n").unwrap();
        let section: MoleculeSection = toml::from_str(&format!(
            "runners = \"127.0.0.1\"\ntokenFile = {:?}\n",
            token
        ))
        .unwrap();
        assert!(section.client().is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_runner_image_is_a_harness_images_key() {
        let digest = format!(
            "registry.example/daimyo-harness-workflow-runner@sha256:{}",
            "b".repeat(64)
        );
        let config = dev(&format!(
            "[harness.images]\nworkflow-runner = \"{digest}\"\n"
        ))
        .unwrap();
        assert_eq!(
            config.harness.runner_image().as_deref(),
            Some(digest.as_str())
        );
        assert!(
            config.harness.harness_images().is_empty(),
            "the runner is no harness kind"
        );
        assert_eq!(dev("").unwrap().harness.runner_image(), None);
    }

    #[test]
    fn the_built_in_dreamer_is_configured_by_memory_model_and_budget() {
        let config = dev("[memory]\ndreamerModel = \"moira/flash\"\n").unwrap();
        assert_eq!(config.memory.dreamer_model, "moira/flash");
        assert_eq!(config.memory.dreamer_budget_usd, 0.25);
        let unset = dev("").unwrap();
        assert!(unset.memory.dreamer_model.is_empty());
        assert!(
            dev("[memory]\ndreamerAgent = \"dreamer/dreamer.dream\"\n").is_err(),
            "the dreamer is no longer named by an agent key"
        );
    }

    #[test]
    fn mcp_hosts_cover_the_service_dns_names_and_extras() {
        let mut config = dev("").unwrap();
        assert!(config.mcp_allowed_hosts.is_empty(), "no extras by default");
        config.mcp_allowed_hosts = vec!["daimyo.lan".to_owned()];
        config.api_upstream = Url::parse("http://daimyo-api.daimyo-system.svc:8080").unwrap();
        assert_eq!(
            config.mcp_hosts(),
            [
                "daimyo-api",
                "daimyo-api.daimyo-system",
                "daimyo-api.daimyo-system.svc",
                "daimyo-api.daimyo-system.svc.cluster.local",
                "daimyo.lan",
            ]
        );
        config.api_upstream = Url::parse("http://daimyo-api:8080").unwrap();
        assert_eq!(config.mcp_hosts(), ["daimyo-api", "daimyo.lan"]);
    }

    #[test]
    fn mcp_webhooks_section_defaults_to_strict_public_and_accepts_overrides() {
        let default_cfg = dev("").unwrap().mcp_webhooks.to_api_config().unwrap();
        assert!(default_cfg.allowed_hosts.is_empty());
        assert!(default_cfg.private_allowed_hosts.is_empty());
        assert!(!default_cfg.allow_private_hosts);
        assert!(default_cfg.allow_no_expiry);

        let custom = dev("[mcpWebhooks]\n\
             allowedHosts = [\"*.home.shdr.ch\"]\n\
             privateAllowedHosts = [\"*.home.shdr.ch\", \"*.svc.cluster.local\"]\n\
             allowPrivateHosts = false\n\
             maxSubscriptionsPerPrincipal = 25\n\
             allowNoExpiry = false\n")
        .unwrap()
        .mcp_webhooks
        .to_api_config()
        .unwrap();
        assert_eq!(custom.allowed_hosts, ["*.home.shdr.ch"]);
        assert_eq!(
            custom.private_allowed_hosts,
            ["*.home.shdr.ch", "*.svc.cluster.local"]
        );
        assert!(!custom.allow_private_hosts);
        assert_eq!(custom.max_subscriptions_per_principal, 25);
        assert!(!custom.allow_no_expiry);
        assert!(dev("[mcpWebhooks]\nunknownKey = true\n").is_err());
    }

    #[test]
    fn nix_section_defaults_to_disabled_and_parses_overrides() {
        let default_cfg = dev("").unwrap().nix;
        assert_eq!(default_cfg.image, None);
        assert!(default_cfg.substituters.is_empty());
        assert!(default_cfg.trusted_public_keys.is_empty());
        assert_eq!(default_cfg.store_size_limit, "10Gi");
        assert_eq!(default_cfg.to_launcher_config(), None);

        let blank = dev("[nix]\nimage = \"\"\n").unwrap().nix;
        assert_eq!(blank.to_launcher_config(), None);

        let custom = dev(
            "[nix]\n\
             image = \"registry.example/daimyo-nix@sha256:abcd\"\n\
             substituters = [\"http://ncps.nix-cache.svc.cluster.local:8501\", \"https://cache.nixos.org\"]\n\
             trustedPublicKeys = [\"nix-cache.home.shdr.ch:AAA=\", \"cache.nixos.org-1:BBB=\"]\n\
             storeSizeLimit = \"20Gi\"\n",
        )
        .unwrap()
        .nix
        .to_launcher_config()
        .expect("configured nix");
        assert_eq!(custom.image, "registry.example/daimyo-nix@sha256:abcd");
        assert_eq!(
            custom.substituters,
            [
                "http://ncps.nix-cache.svc.cluster.local:8501",
                "https://cache.nixos.org"
            ]
        );
        assert_eq!(
            custom.trusted_public_keys,
            ["nix-cache.home.shdr.ch:AAA=", "cache.nixos.org-1:BBB="]
        );
        assert_eq!(custom.store_size_limit, "20Gi");

        assert!(dev("[nix]\nunknownKey = true\n").is_err());
    }

    #[test]
    fn nats_connections_take_a_creds_file_or_a_password_user() {
        let config = dev("").unwrap();
        assert_eq!(config.nats.default.auth, NatsAuth::None, "dev: one account");

        let config = dev("[nats.orgs.\"seven30\"]\nurl = \"nats://n:4222\"\n\
             user = \"org-seven30\"\npasswordFile = \"/p/org-seven30\"\n")
        .unwrap();
        assert_eq!(
            config.nats.orgs["seven30"].auth,
            NatsAuth::UserPassword {
                user: "org-seven30".to_owned(),
                password_file: "/p/org-seven30".into(),
            }
        );

        for bad in [
            "user = \"u\"\n",
            "passwordFile = \"/p\"\n",
            "credsFile = \"/c\"\nuser = \"u\"\npasswordFile = \"/p\"\n",
            "clientCertFile = \"/tls/tls.crt\"\n",
            "clientKeyFile = \"/tls/tls.key\"\n",
        ] {
            let err = dev(&format!(
                "[nats.orgs.\"x1\"]\nurl = \"nats://n:4222\"\n{bad}"
            ))
            .expect_err(bad);
            assert!(err.to_string().contains("nats `"), "{err}");
        }

        let mtls = dev(
            "[nats.orgs.\"personal\"]\nurl = \"tls://aether-nats:4222\"\n\
             caFile = \"/tls/ca.crt\"\n\
             clientCertFile = \"/tls/personal/tls.crt\"\n\
             clientKeyFile = \"/tls/personal/tls.key\"\n\
             [nats.streams]\nreplicas = 3\ntasksMaxAge = \"24h\"\n\
             workflowsMaxAge = \"30d\"\nauditMaxAge = \"24h\"\ntriggersMaxAge = \"7d\"\n",
        )
        .unwrap();
        assert_eq!(mtls.nats.orgs["personal"].auth, NatsAuth::None);
        assert_eq!(
            mtls.nats.orgs["personal"].tls.ca_file,
            Some("/tls/ca.crt".into())
        );
        assert_eq!(
            mtls.nats.orgs["personal"].tls.client_cert_file,
            Some("/tls/personal/tls.crt".into())
        );
        assert_eq!(
            mtls.nats.orgs["personal"].tls.client_key_file,
            Some("/tls/personal/tls.key".into())
        );
        assert_eq!(mtls.nats.streams.policy.replicas, 3);
        assert_eq!(
            mtls.nats.streams.policy.tasks_max_age,
            std::time::Duration::from_secs(24 * 60 * 60)
        );
        assert_eq!(
            mtls.nats.streams.policy.audit_max_age,
            std::time::Duration::from_secs(24 * 60 * 60)
        );
        assert_eq!(mtls.nats.streams.copies, StreamCopies::default());
        assert_eq!(
            dev("[nats.streams]\npublishAudit = true\npublishSessionLog = false\n")
                .unwrap()
                .nats
                .streams
                .copies,
            StreamCopies {
                audit: true,
                session_log: false,
            }
        );
        assert!(dev("[nats.streams]\nreplicas = 0\n").is_err());
        assert!(dev("[nats.streams]\ntasksMaxAge = \"0s\"\n").is_err());
    }

    #[test]
    fn chart_supports_external_mtls_nats_and_stream_policy() {
        let docs = render_chart(&[
            "--set",
            "nats.enabled=false",
            "--set",
            "natsAccounts.enabled=false",
            "--set",
            "config.nats.default.url=tls://aether-nats.events.svc.cluster.local:4222",
            "--set",
            "config.nats.default.caFile=/var/run/daimyo/nats-ca/ca.crt",
            "--set",
            "config.nats.default.clientCertFile=/var/run/daimyo/nats-tls/default/tls.crt",
            "--set",
            "config.nats.default.clientKeyFile=/var/run/daimyo/nats-tls/default/tls.key",
            "--set",
            "config.nats.streams.replicas=3",
            "--set",
            "config.nats.streams.tasksMaxAge=24h",
            "--set",
            "config.nats.streams.auditMaxAge=24h",
            "--set",
            "config.nats.streams.publishSessionLog=false",
            "--set",
            "config.nats.orgs.personal.url=tls://aether-nats.events.svc.cluster.local:4222",
            "--set",
            "config.nats.orgs.personal.caFile=/var/run/daimyo/nats-ca/ca.crt",
            "--set",
            "config.nats.orgs.personal.clientCertFile=/var/run/daimyo/nats-tls/personal/tls.crt",
            "--set",
            "config.nats.orgs.personal.clientKeyFile=/var/run/daimyo/nats-tls/personal/tls.key",
        ]);
        assert!(
            !docs.iter().any(|doc| doc["kind"] == "StatefulSet"
                && doc["metadata"]["name"] == "daimyo-nats")
        );
        let config = rendered_config(&docs);
        assert_eq!(
            config.nats.default.url,
            "tls://aether-nats.events.svc.cluster.local:4222"
        );
        assert_eq!(config.nats.default.auth, NatsAuth::None);
        assert_eq!(
            config.nats.default.tls.ca_file,
            Some("/var/run/daimyo/nats-ca/ca.crt".into())
        );
        assert_eq!(
            config.nats.default.tls.client_cert_file,
            Some("/var/run/daimyo/nats-tls/default/tls.crt".into())
        );
        assert_eq!(config.nats.streams.policy.replicas, 3);
        assert_eq!(
            config.nats.streams.copies,
            StreamCopies {
                audit: false,
                session_log: false,
            }
        );
        assert_eq!(
            config.nats.streams.policy.tasks_max_age,
            std::time::Duration::from_secs(24 * 60 * 60)
        );
        assert_eq!(
            config.nats.orgs["personal"].tls.client_cert_file,
            Some("/var/run/daimyo/nats-tls/personal/tls.crt".into())
        );
    }

    /// `helm template daimyo deploy/helm/daimyo` with `args`; `helm` comes
    /// from `DAIMYO_TEST_HELM` (default `helm` on `PATH`).
    fn helm_template(args: &[&str]) -> std::process::Output {
        let chart = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/helm/daimyo");
        let helm = std::env::var("DAIMYO_TEST_HELM").unwrap_or_else(|_| "helm".to_owned());
        std::process::Command::new(&helm)
            .args(["template", "daimyo"])
            .arg(&chart)
            .args(["--namespace", "daimyo-system"])
            .args(args)
            .output()
            .unwrap_or_else(|err| panic!("cannot run `{helm}` ({err}); set DAIMYO_TEST_HELM"))
    }

    /// The rendered chart's documents.
    fn render_chart(args: &[&str]) -> Vec<serde_yaml::Value> {
        let out = helm_template(args);
        assert!(
            out.status.success(),
            "helm template failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_yaml::Deserializer::from_slice(&out.stdout)
            .map(|doc| serde_yaml::Value::deserialize(doc).expect("yaml document"))
            .filter(|doc| !doc.is_null())
            .collect()
    }

    fn find<'a>(docs: &'a [serde_yaml::Value], kind: &str, name: &str) -> &'a serde_yaml::Value {
        docs.iter()
            .find(|doc| doc["kind"] == kind && doc["metadata"]["name"] == name)
            .unwrap_or_else(|| panic!("chart renders no {kind} {name}"))
    }

    fn rendered_config(docs: &[serde_yaml::Value]) -> Config {
        let toml = find(docs, "ConfigMap", "daimyo-config")["data"]["daimyo.toml"]
            .as_str()
            .expect("daimyo.toml");
        toml::from_str(toml).expect("the rendered daimyo.toml parses")
    }

    const CHART_ORGS: [&str; 3] = ["seven30", "attaining", "personal"];

    #[test]
    fn chart_renders_default_and_overridden_polling_backstop() {
        assert_eq!(
            rendered_config(&render_chart(&[]))
                .polling
                .backstop()
                .as_millis(),
            5_000
        );
        assert_eq!(
            rendered_config(&render_chart(&["--set", "config.polling.backstopMs=60000"]))
                .polling
                .backstop()
                .as_secs(),
            60
        );
    }

    #[test]
    fn chart_serves_the_git_proxy_to_swarm_sandbox_members_only_by_default() {
        let docs = render_chart(&[]);
        let proxy = rendered_config(&docs)
            .sandbox
            .git_proxy
            .expect("the chart enables the git proxy");
        assert!(proxy.enabled);
        assert_eq!(proxy.scope, GitProxyScope::SwarmSandbox);
        // Sandboxes reach the git-only listener through the API Service.
        assert_eq!(proxy.listen(), "0.0.0.0:8082");
        assert_eq!(
            proxy.base_url.unwrap().as_str(),
            "http://daimyo-api.daimyo-system.svc.cluster.local:8082/v1/git/"
        );
        let git_port = |docs: &[serde_yaml::Value]| {
            let service = find(docs, "Service", "daimyo-api")["spec"]["ports"]
                .as_sequence()
                .unwrap()
                .iter()
                .find(|p| p["name"] == "git")
                .cloned();
            let container =
                find(docs, "Deployment", "daimyo-server")["spec"]["template"]["spec"]["containers"]
                    .as_sequence()
                    .unwrap()
                    .iter()
                    .flat_map(|c| c["ports"].as_sequence().cloned().unwrap_or_default())
                    .find(|p| p["name"] == "git");
            (service, container)
        };
        let (service, container) = git_port(&docs);
        let service = service.expect("the API Service has a git port");
        assert_eq!(service["port"], 8082);
        assert_eq!(service["targetPort"], "git");
        assert_eq!(
            container.expect("the server has a git port")["containerPort"],
            8082
        );
        let moved = rendered_config(&render_chart(&[
            "--set",
            "config.sandbox.gitProxy.port=9443",
        ]))
        .sandbox
        .git_proxy
        .unwrap();
        assert_eq!(moved.listen(), "0.0.0.0:9443");
        assert_eq!(
            moved.base_url.unwrap().as_str(),
            "http://daimyo-api.daimyo-system.svc.cluster.local:9443/v1/git/"
        );
        let all = rendered_config(&render_chart(&[
            "--set",
            "config.sandbox.gitProxy.scope=all",
            "--set",
            "config.sandbox.gitProxy.baseUrl=http://daimyo.daimyo.svc:8080/v1/git/",
        ]))
        .sandbox
        .git_proxy
        .unwrap();
        assert_eq!(all.scope, GitProxyScope::All);
        assert!(all.base_url.is_some());
        let off_docs = render_chart(&["--set", "config.sandbox.gitProxy.enabled=false"]);
        assert!(rendered_config(&off_docs).sandbox.git_proxy.is_none());
        assert_eq!(git_port(&off_docs), (None, None), "no git port when off");
    }

    #[test]
    fn chart_renders_default_and_overridden_nix_config() {
        assert!(
            rendered_config(&render_chart(&[]))
                .nix
                .to_launcher_config()
                .is_none()
        );
        let configured = rendered_config(&render_chart(&[
            "--set",
            "config.nix.image=registry.example.test/daimyo-nix:v1",
            "--set",
            "config.nix.substituters[0]=http://ncps.nix-cache.svc.cluster.local:8501",
            "--set",
            "config.nix.substituters[1]=https://cache.nixos.org",
            "--set",
            "config.nix.trustedPublicKeys[0]=nix-cache:AAA=",
            "--set",
            "config.nix.storeSizeLimit=12Gi",
        ]))
        .nix
        .to_launcher_config()
        .expect("configured nix section produces launcher NixConfig");
        assert_eq!(configured.image, "registry.example.test/daimyo-nix:v1");
        assert_eq!(
            configured.substituters,
            vec![
                "http://ncps.nix-cache.svc.cluster.local:8501".to_owned(),
                "https://cache.nixos.org".to_owned(),
            ]
        );
        assert_eq!(
            configured.trusted_public_keys,
            vec!["nix-cache:AAA=".to_owned()]
        );
        assert_eq!(configured.store_size_limit, "12Gi");
    }

    #[test]
    fn chart_renders_an_account_per_org() {
        let docs = render_chart(&[]);

        // The Secret: one password per user and the accounts config.
        let secret: k8s_openapi::api::core::v1::Secret =
            serde_yaml::from_value(find(&docs, "Secret", "daimyo-nats-auth").clone())
                .expect("secret");
        let data = secret.data.expect("secret data");
        let text = |key: &str| {
            String::from_utf8(
                data.get(key)
                    .unwrap_or_else(|| panic!("key {key}"))
                    .0
                    .clone(),
            )
            .expect("utf-8")
        };
        let accounts = text("accounts.conf");
        let mut users = vec![("DAIMYO".to_owned(), "daimyo".to_owned())];
        users.extend(CHART_ORGS.map(|org| (org.to_owned(), format!("org-{org}"))));
        for (account, user) in &users {
            let password = text(user);
            assert_eq!(password.len(), 40, "{user}: generated password");
            assert!(
                accounts.contains(&format!(
                    "  \"{account}\": {{\n    jetstream: enabled\n    users: [{{user: \"{user}\", password: \"{password}\"}}]\n  }}"
                )),
                "account {account} with user {user} in:\n{accounts}"
            );
        }
        assert_eq!(data.len(), users.len() + 1, "only users and accounts.conf");

        // NATS includes the accounts from the mounted Secret...
        let nats_conf = find(&docs, "ConfigMap", "daimyo-nats-config")["data"]["nats.conf"]
            .as_str()
            .expect("nats.conf");
        assert!(
            nats_conf.contains("include ../nats-auth/accounts.conf;"),
            "{nats_conf}"
        );
        let nats = &find(&docs, "StatefulSet", "daimyo-nats")["spec"]["template"]["spec"];
        let volume = nats["volumes"]
            .as_sequence()
            .expect("volumes")
            .iter()
            .find(|v| v["secret"]["secretName"] == "daimyo-nats-auth")
            .expect("the accounts Secret is a NATS volume");
        let container = nats["containers"]
            .as_sequence()
            .expect("containers")
            .iter()
            .find(|c| c["name"] == "nats")
            .expect("nats container");
        assert!(
            container["volumeMounts"]
                .as_sequence()
                .expect("mounts")
                .iter()
                .any(|m| m["name"] == volume["name"] && m["mountPath"] == "/etc/nats-auth"),
            "the accounts Secret is mounted at /etc/nats-auth"
        );

        // ...and the config is one nats-server accepts.
        let dir = std::env::temp_dir().join(format!("daimyo-chart-nats-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("nats-config")).expect("dir");
        std::fs::create_dir_all(dir.join("nats-auth")).expect("dir");
        std::fs::write(dir.join("nats-config/nats.conf"), nats_conf).expect("write");
        std::fs::write(dir.join("nats-auth/accounts.conf"), &accounts).expect("write");
        let nats_server =
            std::env::var("DAIMYO_TEST_NATS_SERVER").unwrap_or_else(|_| "nats-server".to_owned());
        let check = std::process::Command::new(&nats_server)
            .args(["-t", "-c"])
            .arg(dir.join("nats-config/nats.conf"))
            .env("SERVER_NAME", "daimyo-nats-0")
            .output()
            .unwrap_or_else(|err| {
                panic!("cannot run `{nats_server}` ({err}); set DAIMYO_TEST_NATS_SERVER")
            });
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            check.status.success(),
            "nats-server rejects the rendered config: {}",
            String::from_utf8_lossy(&check.stderr)
        );

        // The server logs each org into its own account.
        let config = rendered_config(&docs);
        assert_eq!(
            config.nats.default.auth,
            NatsAuth::UserPassword {
                user: "daimyo".to_owned(),
                password_file: "/etc/daimyo/secrets/nats/daimyo".into(),
            }
        );
        assert_eq!(config.nats.orgs.len(), CHART_ORGS.len());
        for org in CHART_ORGS {
            let conn = &config.nats.orgs[org];
            assert_eq!(conn.url, "nats://daimyo-nats:4222");
            assert_eq!(
                conn.auth,
                NatsAuth::UserPassword {
                    user: format!("org-{org}"),
                    password_file: format!("/etc/daimyo/secrets/nats/org-{org}").into(),
                }
            );
        }
        let server = &find(&docs, "Deployment", "daimyo-server")["spec"]["template"]["spec"];
        let projected: Vec<&str> = server["volumes"]
            .as_sequence()
            .expect("volumes")
            .iter()
            .find(|v| v["secret"]["secretName"] == "daimyo-nats-auth")
            .expect("the server mounts the accounts Secret")["secret"]["items"]
            .as_sequence()
            .expect("items")
            .iter()
            .map(|item| item["key"].as_str().expect("key"))
            .collect();
        assert_eq!(
            projected,
            ["daimyo", "org-seven30", "org-attaining", "org-personal"],
            "the server gets the passwords, not accounts.conf"
        );
    }

    #[test]
    fn chart_limits_nats_clients_to_daimyo_pods() {
        let ingress = |docs: &[serde_yaml::Value]| {
            let policy = find(docs, "NetworkPolicy", "daimyo-nats");
            assert_eq!(
                policy["spec"]["podSelector"]["matchLabels"]["app.kubernetes.io/name"],
                "nats"
            );
            assert_eq!(policy["spec"]["policyTypes"][0], "Ingress");
            let clients = &policy["spec"]["ingress"][0];
            assert_eq!(clients["ports"][0]["port"], 4222);
            assert_eq!(
                policy["spec"]["ingress"][1]["ports"][0]["port"], 6222,
                "routes between NATS pods"
            );
            clients["from"]
                .as_sequence()
                .expect("peers")
                .iter()
                .map(|peer| {
                    assert!(peer["namespaceSelector"].is_null(), "same namespace only");
                    serde_yaml::to_string(&peer["podSelector"]["matchLabels"]).expect("yaml")
                })
                .collect::<Vec<_>>()
        };
        let daimyo = "app.kubernetes.io/name: daimyo\napp.kubernetes.io/instance: daimyo\n";
        let harness = "app.kubernetes.io/part-of: daimyo-e2e\n";

        assert_eq!(ingress(&render_chart(&[])), [daimyo]);
        assert_eq!(
            ingress(&render_chart(&[
                "--set",
                "networkPolicy.nats.allowE2eHarness=true"
            ])),
            [daimyo, harness]
        );
        let off = render_chart(&["--set", "networkPolicy.nats.create=false"]);
        assert!(
            !off.iter()
                .any(|doc| doc["kind"] == "NetworkPolicy"
                    && doc["metadata"]["name"] == "daimyo-nats")
        );
    }

    #[test]
    fn chart_omits_the_priority_class_until_it_is_set() {
        let unset = rendered_config(&render_chart(&[]));
        assert!(
            unset.launcher.priority_class.is_empty(),
            "an empty value must not render, or pods would take a blank class"
        );

        let set = rendered_config(&render_chart(&[
            "--set",
            "config.launcher.priorityClass=aether-app",
        ]));
        assert_eq!(set.launcher.priority_class, "aether-app");
    }

    #[test]
    fn chart_migrate_hook_waits_for_the_db_then_migrates_with_no_role() {
        // The hook runs the new image with the rendered config and DB
        // secrets, waits for the DB to accept connections, then applies
        // pending migrations and exits. It is an upgrade-only hook: on install
        // the server Deployment migrates instead (no DB exists before it).
        let docs = render_chart(&[]);
        let job = find(&docs, "Job", "daimyo-migrate");
        assert_eq!(
            job["metadata"]["annotations"]["helm.sh/hook"], "pre-upgrade",
            "migrations run before the server pods roll on upgrade"
        );
        assert_eq!(job["spec"]["backoffLimit"], 0, "one attempt");
        assert_eq!(
            job["metadata"]["annotations"]["helm.sh/hook-delete-policy"],
            "before-hook-creation,hook-succeeded"
        );
        let spec = &job["spec"]["template"]["spec"];
        assert_eq!(spec["restartPolicy"], "Never");
        // No ServiceAccount token: `serve --roles none --migrate` exits after
        // migrating without touching NATS, OpenBao or Kubernetes.
        assert_eq!(spec["automountServiceAccountToken"], false);
        assert!(spec["serviceAccountName"].is_null());

        let init: Vec<&str> = spec["initContainers"]
            .as_sequence()
            .expect("init containers")
            .iter()
            .map(|c| c["name"].as_str().expect("init name"))
            .collect();
        assert_eq!(init, ["wait-for-db", "render-config"]);

        // The wait probes the DB host:port of the owner URL and fails the
        // hook (hence the upgrade) past its bounded budget.
        let wait = &spec["initContainers"][0];
        let script = wait["command"][2].as_str().expect("wait script");
        assert!(
            script.contains("daimyo-pg-rw:5432"),
            "wait probes the owner URL host:port: {script}"
        );
        assert!(script.contains("nc -z"), "tcp probe: {script}");
        assert!(script.contains("+ 300"), "bounded budget: {script}");

        // The migrate container runs the new image with `--roles none
        // --migrate`, and mounts no OpenBao token or SA token.
        let migrate = &spec["containers"][0];
        assert_eq!(migrate["name"], "migrate");
        assert_eq!(
            migrate["args"]
                .as_sequence()
                .expect("args")
                .iter()
                .map(|a| a.as_str().expect("arg"))
                .collect::<Vec<_>>(),
            [
                "--config",
                "/etc/daimyo/daimyo.toml",
                "serve",
                "--roles",
                "none",
                "--migrate"
            ]
        );
        let mounts: Vec<&str> = migrate["volumeMounts"]
            .as_sequence()
            .expect("mounts")
            .iter()
            .map(|m| m["name"].as_str().expect("mount"))
            .collect();
        assert!(
            !mounts.contains(&"openbao-token"),
            "the hook mounts no OpenBao credential: {mounts:?}"
        );
        let volumes: Vec<&str> = spec["volumes"]
            .as_sequence()
            .expect("volumes")
            .iter()
            .map(|v| v["name"].as_str().expect("volume"))
            .collect();
        assert!(
            !volumes.contains(&"openbao-token"),
            "the hook mounts no OpenBao volume: {volumes:?}"
        );

        // Disabled means gone: aether sets this while the hook stays unsafe.
        let off = render_chart(&["--set", "migrate.enabled=false"]);
        assert!(
            !off.iter()
                .any(|doc| doc["kind"] == "Job" && doc["metadata"]["name"] == "daimyo-migrate")
        );
    }

    #[test]
    fn chart_without_nats_accounts_shares_one_account() {
        let docs = render_chart(&[
            "--set",
            "natsAccounts.enabled=false",
            "--set",
            "nats.config.merge=null",
            "--set-json",
            "nats.podTemplate.patch=[]",
            "--set-json",
            "nats.container.patch=[]",
        ]);
        assert!(
            !docs.iter().any(|doc| doc["kind"] == "Secret"
                && doc["metadata"]["name"] == "daimyo-nats-auth")
        );
        let config = rendered_config(&docs);
        assert_eq!(config.nats.default.auth, NatsAuth::None);
        assert!(config.nats.orgs.is_empty());

        // Turning accounts off but leaving the subchart's include would crash
        // NATS on a missing file: the chart refuses to render.
        let out = helm_template(&["--set", "natsAccounts.enabled=false"]);
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("natsAccounts.enabled=false"),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn openbao_auth_is_a_token_file_or_kubernetes() {
        let transit = |auth: &str| {
            toml::from_str::<SignerSection>(&format!(
                "kind = \"transit\"\naddress = \"https://bao.example\"\n{auth}"
            ))
            .map(|signer| signer.openbao_auth())
        };
        assert_eq!(
            transit("kubernetes = { mount = \"kubernetes-aether\", role = \"r\" }\n")
                .unwrap()
                .unwrap(),
            OpenBaoAuthMethod::Kubernetes {
                mount: "kubernetes-aether".to_owned(),
                role: "r".to_owned(),
                jwt_file: "/var/run/secrets/openbao/token".into(),
            }
        );
        assert_eq!(
            transit("tokenFile = \"/t\"\n").unwrap().unwrap(),
            OpenBaoAuthMethod::TokenFile("/t".into())
        );
        let neither = transit("").unwrap().expect_err("no auth");
        assert!(neither.contains("signer.kubernetes"), "{neither}");
        let both = transit("tokenFile = \"/t\"\nkubernetes = { role = \"r\" }\n")
            .unwrap()
            .expect_err("both");
        assert!(both.contains("exclude"), "{both}");
        assert!(
            transit("kubernetes = { mount = \"m\" }\n").is_err(),
            "role is required"
        );
    }

    /// The server pod's volume and mount named `openbao-token`.
    fn openbao_volume(docs: &[serde_yaml::Value]) -> (serde_yaml::Value, serde_yaml::Value) {
        let server = &find(docs, "Deployment", "daimyo-server")["spec"]["template"]["spec"];
        let volume = server["volumes"]
            .as_sequence()
            .expect("volumes")
            .iter()
            .find(|v| v["name"] == "openbao-token")
            .expect("the openbao-token volume")
            .clone();
        let mount = server["containers"][0]["volumeMounts"]
            .as_sequence()
            .expect("mounts")
            .iter()
            .find(|m| m["name"] == "openbao-token")
            .expect("the openbao-token mount")
            .clone();
        let render_config = server["initContainers"]
            .as_sequence()
            .expect("init containers")
            .iter()
            .find(|c| c["name"] == "render-config")
            .expect("render-config init container");
        let init = render_config["volumeMounts"]
            .as_sequence()
            .expect("init mounts");
        assert!(
            !init.iter().any(|m| m["name"] == "openbao-token"),
            "render-config never copies the OpenBao credential"
        );
        (volume, mount)
    }

    #[test]
    fn chart_mounts_a_projected_token_for_kubernetes_auth() {
        let docs = render_chart(&[
            "--set",
            "openbao.kubernetesAuth.mount=kubernetes-aether",
            "--set",
            "openbao.kubernetesAuth.role=aether-k8s-daimyo-server",
        ]);
        let (volume, mount) = openbao_volume(&docs);
        let source = &volume["projected"]["sources"][0]["serviceAccountToken"];
        assert_eq!(source["audience"], "https://bao.home.shdr.ch");
        assert_eq!(source["path"], "token");
        assert_eq!(mount["mountPath"], "/var/run/secrets/openbao");
        let server = &find(&docs, "Deployment", "daimyo-server")["spec"]["template"]["spec"];
        assert_eq!(server["automountServiceAccountToken"], true);

        let config = rendered_config(&docs);
        let expected = OpenBaoAuthMethod::Kubernetes {
            mount: "kubernetes-aether".to_owned(),
            role: "aether-k8s-daimyo-server".to_owned(),
            jwt_file: "/var/run/secrets/openbao/token".into(),
        };
        assert_eq!(config.signer.openbao_auth().unwrap(), expected);
        assert_eq!(config.secrets.openbao_auth().unwrap(), expected);

        let audience = render_chart(&[
            "--set",
            "openbao.kubernetesAuth.role=r",
            "--set",
            "openbao.kubernetesAuth.audience=https://bao.example",
        ]);
        assert_eq!(
            openbao_volume(&audience).0["projected"]["sources"][0]["serviceAccountToken"]["audience"],
            "https://bao.example"
        );
    }

    #[test]
    fn chart_mounts_the_token_secret_for_token_auth() {
        let docs = render_chart(&[]);
        let (volume, mount) = openbao_volume(&docs);
        assert_eq!(volume["secret"]["secretName"], "daimyo-openbao");
        assert_eq!(volume["secret"]["items"][0]["path"], "token");
        assert_eq!(mount["mountPath"], "/var/run/secrets/openbao");
        let config = rendered_config(&docs);
        let expected = OpenBaoAuthMethod::TokenFile("/var/run/secrets/openbao/token".into());
        assert_eq!(config.signer.openbao_auth().unwrap(), expected);
        assert_eq!(config.secrets.openbao_auth().unwrap(), expected);

        // `auth: token` wins over a configured role.
        let forced = render_chart(&[
            "--set",
            "openbao.auth=token",
            "--set",
            "openbao.kubernetesAuth.role=r",
        ]);
        assert!(openbao_volume(&forced).0["secret"].is_mapping());

        for (args, needle) in [
            (
                &["--set", "openbao.auth=kubernetes"][..],
                "kubernetesAuth.role",
            ),
            (
                &["--set", "config.signer.tokenFile=/t"][..],
                "config.signer.tokenFile was removed",
            ),
            (
                &["--set", "secretFiles.openbaoToken.secretName=x"][..],
                "secretFiles.openbaoToken was removed",
            ),
        ] {
            let out = helm_template(args);
            assert!(!out.status.success(), "{args:?} renders");
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(stderr.contains(needle), "{args:?}: {stderr}");
        }
    }

    #[test]
    fn chart_renders_workspace_pvc_warm_pools_and_tasks_rbac() {
        let docs = render_chart(&[
            "--set",
            "config.launcher.workspace.kind=pvc",
            "--set",
            "config.launcher.workspace.storageClass=ceph-rbd",
            "--set",
            "config.launcher.workspace.snapshotClass=ceph-rbd",
            "--set",
            "config.launcher.workspace.defaultSize=20Gi",
            "--set",
            "config.launcher.workspace.pvcGraceSecs=86400",
            "--set",
            "config.launcher.workspace.compactionIntervalSecs=300",
            "--set",
            "config.sandbox.warmPools.personal/dev.template=dev-sandbox",
            "--set",
            "config.sandbox.warmPools.personal/dev.warmpool=dev-sandbox",
        ]);
        let config = rendered_config(&docs);
        assert_eq!(config.launcher.workspace.kind, WorkspaceKind::Pvc);
        assert_eq!(config.launcher.workspace.storage_class, "ceph-rbd");
        assert_eq!(config.launcher.workspace.snapshot_class, "ceph-rbd");
        assert_eq!(config.launcher.workspace.default_size, "20Gi");
        assert_eq!(config.launcher.workspace.pvc_grace_secs, 86_400);
        assert_eq!(config.launcher.workspace.compaction_interval_secs, 300);
        let engine_pvc = config
            .launcher
            .workspace
            .to_engine_config()
            .expect("pvc workspace enabled");
        assert_eq!(engine_pvc.storage_class, "ceph-rbd");
        assert_eq!(
            config.sandbox.warm_pools.get("personal/dev"),
            Some(&SandboxWarmPoolSection {
                template: "dev-sandbox".to_owned(),
                warmpool: Some("dev-sandbox".to_owned()),
            })
        );

        let role = docs
            .iter()
            .find(|doc| {
                doc["kind"] == "Role"
                    && doc["metadata"]["name"] == "daimyo-tasks"
                    && doc["metadata"]["namespace"] == "personal-tasks"
            })
            .expect("personal-tasks Role");
        let rules = role["rules"].as_sequence().expect("rules sequence");
        let has_rule = |group: &str, resource: &str| {
            rules.iter().any(|rule| {
                rule["apiGroups"]
                    .as_sequence()
                    .is_some_and(|gs| gs.iter().any(|g| g.as_str() == Some(group)))
                    && rule["resources"]
                        .as_sequence()
                        .is_some_and(|rs| rs.iter().any(|r| r.as_str() == Some(resource)))
            })
        };
        assert!(has_rule("", "persistentvolumeclaims"));
        assert!(has_rule("snapshot.storage.k8s.io", "volumesnapshots"));
        assert!(has_rule("extensions.agents.x-k8s.io", "sandboxclaims"));
        assert!(has_rule("agents.x-k8s.io", "sandboxes"));
    }

    #[test]
    fn search_section_defaults_env_overrides_and_validation() {
        let default = dev("")
            .unwrap()
            .search
            .resolve_with_lookup(|_| None)
            .expect("default postgres config validates");
        assert_eq!(default.backend, daimyo_engine::SearchBackendKind::Postgres);

        // TOML configures delphi; env vars can override individual fields.
        let toml_delphi = dev("[search]\nbackend = \"delphi\"\n[search.delphi]\n\
             url = \"http://delphi.delphi.svc.cluster.local:8080\"\n\
             tokenFile = \"/var/run/secrets/delphi/token\"\n\
             egressOrgs = [\"personal\"]\n")
        .unwrap()
        .search
        .resolve_with_lookup(|k| match k {
            "DAIMYO_DELPHI_TIMEOUT_MS" => Some("7500".to_owned()),
            _ => None,
        })
        .expect("toml delphi resolves");
        assert_eq!(
            toml_delphi.backend,
            daimyo_engine::SearchBackendKind::Delphi
        );
        assert_eq!(
            toml_delphi.delphi.url,
            "http://delphi.delphi.svc.cluster.local:8080"
        );
        assert!(toml_delphi.delphi.egress_allowed_for_org("personal"));
        assert!(!toml_delphi.delphi.egress_allowed_for_org("seven30"));
        assert_eq!(
            toml_delphi.delphi.timeout,
            std::time::Duration::from_millis(7500)
        );

        // Env selects delphi without URL -> fails fast.
        let err = dev("")
            .unwrap()
            .search
            .resolve_with_lookup(|k| match k {
                "DAIMYO_SEARCH_BACKEND" => Some("delphi".to_owned()),
                _ => None,
            })
            .expect_err("delphi without URL must fail");
        assert!(err.contains("DAIMYO_DELPHI_URL"), "{err}");
    }

    #[test]
    fn chart_renders_delphi_search_backend_and_projected_token() {
        // Default chart uses Postgres and does not mount delphi-token.
        let default_docs = render_chart(&[]);
        let default_cfg = rendered_config(&default_docs);
        assert_eq!(
            default_cfg.search.backend,
            daimyo_engine::SearchBackendKind::Postgres
        );
        let default_server =
            &find(&default_docs, "Deployment", "daimyo-server")["spec"]["template"]["spec"];
        assert!(
            !default_server["volumes"]
                .as_sequence()
                .expect("volumes")
                .iter()
                .any(|v| v["name"] == "delphi-token")
        );

        // Delphi enabled: ConfigMap renders [search.delphi], Deployment mounts projected SA token.
        let docs = render_chart(&[
            "--set",
            "search.backend=delphi",
            "--set",
            "search.delphi.url=http://delphi.delphi.svc.cluster.local:8080",
            "--set",
            "search.delphi.egressAllowed=false",
            "--set",
            "search.delphi.egressOrgs[0]=personal",
            "--set",
            "search.delphi.collectionPrefix=daimyo.",
        ]);
        let config = rendered_config(&docs);
        assert_eq!(
            config.search.backend,
            daimyo_engine::SearchBackendKind::Delphi
        );
        assert_eq!(
            config.search.delphi.url.as_deref(),
            Some("http://delphi.delphi.svc.cluster.local:8080")
        );
        assert_eq!(
            config.search.delphi.token_file,
            Some(PathBuf::from("/var/run/secrets/delphi/token"))
        );
        assert!(!config.search.delphi.egress_allowed);
        assert_eq!(config.search.delphi.egress_orgs, vec!["personal"]);

        let server = &find(&docs, "Deployment", "daimyo-server")["spec"]["template"]["spec"];
        let vol = server["volumes"]
            .as_sequence()
            .expect("volumes")
            .iter()
            .find(|v| v["name"] == "delphi-token")
            .expect("delphi-token projected volume");
        let sat = &vol["projected"]["sources"][0]["serviceAccountToken"];
        assert_eq!(sat["audience"], "delphi");
        assert_eq!(sat["path"], "token");

        let mount = server["containers"][0]["volumeMounts"]
            .as_sequence()
            .expect("mounts")
            .iter()
            .find(|m| m["name"] == "delphi-token")
            .expect("delphi-token mount");
        assert_eq!(mount["mountPath"], "/var/run/secrets/delphi");
        assert_eq!(mount["readOnly"], true);

        // Missing URL when search.backend=delphi fails helm template.
        let missing = helm_template(&["--set", "search.backend=delphi"]);
        assert!(!missing.status.success());
        let stderr = String::from_utf8_lossy(&missing.stderr);
        assert!(stderr.contains("search.delphi.url"), "{stderr}");
    }

    #[test]
    fn chart_renders_optional_model_gateway_section() {
        let default_docs = render_chart(&[]);
        let default_toml = find(&default_docs, "ConfigMap", "daimyo-config")["data"]["daimyo.toml"]
            .as_str()
            .expect("daimyo.toml");
        assert!(!default_toml.contains("[modelGateway]"));
        let default_cfg = rendered_config(&default_docs);
        assert!(default_cfg.model_gateway.is_none());

        let gw_docs = render_chart(&[
            "--set",
            "config.modelGateway.upstream=https://gateway.example/v1",
            "--set",
            "config.modelGateway.audience=gateway-audience",
            "--set",
            "config.modelGateway.fundingDomain=daimyo",
        ]);
        let gw_toml = find(&gw_docs, "ConfigMap", "daimyo-config")["data"]["daimyo.toml"]
            .as_str()
            .expect("daimyo.toml");
        assert!(gw_toml.contains("[modelGateway]"));
        let gw_cfg = rendered_config(&gw_docs);
        let gw = gw_cfg
            .model_gateway
            .expect("modelGateway section")
            .to_broker_config()
            .expect("valid modelGateway");
        assert_eq!(gw.upstream.as_str(), "https://gateway.example/v1");
        assert_eq!(gw.audience, "gateway-audience");
        assert_eq!(gw.funding_domain, "daimyo");

        // Missing audience or fundingDomain fails helm template.
        let missing = helm_template(&[
            "--set",
            "config.modelGateway.upstream=https://gateway.example/v1",
        ]);
        assert!(!missing.status.success());
        let stderr = String::from_utf8_lossy(&missing.stderr);
        assert!(stderr.contains("config.modelGateway.audience"), "{stderr}");
    }
}
