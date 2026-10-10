//! The server's configuration file (`daimyo.toml`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use daimyo_types::crd::HarnessKind;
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
    /// Where the broker reads grant secrets from (§9.1).
    pub secrets: SecretsSection,
    /// The default Git host git grants point at (§9.1, Q2).
    pub git: GitSection,
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Socket address of the cluster-internal metrics listener (`GET /metrics`, Q7).
    #[serde(default = "default_metrics_listen")]
    pub metrics_listen: String,
    /// S3-compatible object storage holding archives, artifacts and audit exports (Q5).
    #[serde(default)]
    pub storage: StorageSection,
    /// OpenTelemetry OTLP export (§15.4).
    #[serde(default)]
    pub otel: OtelSection,
    /// The Daimyo API URL the sidecar's API grant points at (§9.1).
    pub api_upstream: Url,
    /// Extra `Host` values `/mcp` accepts (§14.3), e.g. another ingress
    /// name. The public base URL host, loopback and the `apiUpstream`
    /// Service names are always accepted.
    #[serde(default)]
    pub mcp_allowed_hosts: Vec<String>,
    /// Where task pods come from.
    pub launcher: LauncherSection,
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
}

/// One NATS account's connection.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct NatsConnSection {
    /// Server URL, e.g. `nats://localhost:4222`.
    pub url: String,
    /// Optional credentials file for this account.
    #[serde(default)]
    pub creds_file: Option<PathBuf>,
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
    /// File holding the OpenBao token, for `transit`.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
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

/// The LiteLLM gateway the broker mints keys from.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LiteLlmSection {
    /// Gateway base URL.
    pub upstream: Url,
    /// File holding the admin key.
    pub admin_key_file: PathBuf,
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
    /// File holding the OpenBao token, for `openbao`.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    /// Fixed secrets for `static`, as `path -> key -> value` (dev only).
    #[serde(default)]
    pub values: std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>,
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
    /// Image of the `daimyo-sidecar` native sidecar.
    pub sidecar_image: String,
    /// `imagePullSecrets` set on every task pod (private registries).
    #[serde(default)]
    pub image_pull_secrets: Vec<String>,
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
    /// `imagePullPolicy` for the class image; `IfNotPresent` when absent.
    #[serde(default)]
    pub image_pull_policy: Option<String>,
    /// `imagePullSecrets` for sandbox pods; the launcher's when absent.
    #[serde(default)]
    pub image_pull_secrets: Option<Vec<String>>,
}

/// Built-in harness images (§6.3, M7 Y5).
///
/// `[harness.images]` maps each kind (`claude-code`, `codex`, `omp`) to its
/// image pinned to a digest; a harness agent whose kind has no entry does
/// not compile (`HarnessImageMissing`).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HarnessSection {
    /// Image per harness kind, `name@sha256:<hex>`.
    #[serde(default)]
    pub images: BTreeMap<HarnessKind, String>,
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

    /// The dev config plus the `[launcher]` section `scripts/dev-native.sh` supplies.
    fn dev(extra: &str) -> Result<Config, toml::de::Error> {
        let dev = include_str!("../../../deploy/dev/daimyo.toml");
        toml::from_str(&format!(
            "{dev}\n[launcher]\nkind = \"fake\"\nsidecarImage = \"sidecar\"\n{extra}"
        ))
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
            config.harness.images[&HarnessKind::ClaudeCode],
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
}
