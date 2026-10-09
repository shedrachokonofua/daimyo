//! The `daimyo.shdr.ch/v1alpha1` custom resources (§6.1).
//!
//! `Org` is cluster-scoped; `Project`, `Agent` and `ConfigBundle` live in the
//! `org-<org>` namespace. Configuration is append-only: `ConfigBundle` carries
//! every version in `spec.versions` and `Agent.spec.config` pins one (P2).

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use kube::CustomResource;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId};

/// The API group every Daimyo resource belongs to.
pub const GROUP: &str = "daimyo.shdr.ch";
/// The API version of the v1 resources.
pub const VERSION: &str = "v1alpha1";

/// A Kubernetes-style duration such as `45m` or `2h`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Duration(StdDuration);

impl Duration {
    /// Parses a Kubernetes duration: a positive integer plus one of `s`, `m`, `h`, `d`.
    pub fn parse(value: &str) -> Result<Self, String> {
        let (number, unit) = value.split_at(
            value
                .find(|c: char| !c.is_ascii_digit())
                .ok_or_else(|| format!("duration {value:?} has no unit"))?,
        );
        let number: u64 = number
            .parse()
            .map_err(|_| format!("duration {value:?} has a non-numeric amount"))?;
        let seconds = match unit {
            "s" => number,
            "m" => number * 60,
            "h" => number * 3600,
            "d" => number * 86_400,
            other => return Err(format!("duration {value:?} has unknown unit {other:?}")),
        };
        Ok(Self(StdDuration::from_secs(seconds)))
    }

    /// The duration in seconds.
    pub fn as_secs(&self) -> u64 {
        self.0.as_secs()
    }

    /// The duration as a `chrono` time delta.
    pub fn to_time_delta(&self) -> chrono::TimeDelta {
        chrono::TimeDelta::from_std(self.0).expect("duration fits a chrono TimeDelta")
    }
}

impl fmt::Display for Duration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = self.0.as_secs();
        if secs.is_multiple_of(86_400) {
            write!(f, "{}d", secs / 86_400)
        } else if secs.is_multiple_of(3600) {
            write!(f, "{}h", secs / 3600)
        } else if secs.is_multiple_of(60) {
            write!(f, "{}m", secs / 60)
        } else {
            write!(f, "{secs}s")
        }
    }
}

impl TryFrom<String> for Duration {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<Duration> for String {
    fn from(value: Duration) -> Self {
        value.to_string()
    }
}

impl Serialize for Duration {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Duration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// A status condition shared by every Daimyo resource (§6.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Condition {
    /// Condition type, e.g. `Ready` or `Compiled`.
    #[serde(rename = "type")]
    pub r#type: String,
    /// `True`, `False` or `Unknown`.
    pub status: String,
    /// Machine-readable reason, e.g. `ImageNotDigest`.
    pub reason: String,
    /// Human-readable message.
    pub message: String,
    /// When the condition last changed.
    pub last_transition_time: DateTime<Utc>,
}

impl Condition {
    /// Builds a condition stamped with the current time.
    pub fn new(
        r#type: impl Into<String>,
        status: impl Into<String>,
        reason: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            r#type: r#type.into(),
            status: status.into(),
            reason: reason.into(),
            message: message.into(),
            last_transition_time: Utc::now(),
        }
    }
}

/// The status subresource every Daimyo resource carries.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Status {
    /// The resource's conditions, most recent last.
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

impl Status {
    /// Replaces the condition of `r#type`, keeping the previous transition time
    /// when nothing changed.
    pub fn set(&mut self, condition: Condition) {
        if let Some(existing) = self
            .conditions
            .iter_mut()
            .find(|c| c.r#type == condition.r#type)
        {
            if existing.status != condition.status || existing.reason != condition.reason {
                existing.last_transition_time = condition.last_transition_time;
            }
            existing.status = condition.status;
            existing.reason = condition.reason;
            existing.message = condition.message;
        } else {
            self.conditions.push(condition);
        }
    }

    /// The latest condition of `r#type`, if any.
    pub fn get(&self, r#type: &str) -> Option<&Condition> {
        self.conditions.iter().find(|c| c.r#type == r#type)
    }
}

/// How an issuer's claim maps onto a principal (P1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PrincipalMapping {
    /// Claim holding the principal id.
    pub claim: String,
    /// Prefix prepended to the claim value, e.g. `user:` or `ci:`.
    pub prefix: String,
}

/// The claim holding group memberships.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GroupsMapping {
    /// Claim holding the group list.
    pub claim: String,
}

/// A trusted OIDC issuer (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Issuer {
    /// The issuer URL, matched against the token's `iss`.
    pub issuer: Url,
    /// Accepted `aud` values.
    pub audiences: Vec<String>,
    /// How the principal id is derived (P1).
    pub principal: PrincipalMapping,
    /// Optional group claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups: Option<GroupsMapping>,
}

/// The namespaces an org's resources live in (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Namespaces {
    /// Namespace holding the org's CRDs and schema ConfigMaps.
    pub config: String,
    /// Namespace run pods are created in.
    pub runs: String,
}

/// Concurrency quotas (§17).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Quotas {
    /// Concurrent runs allowed; defaults to 10 (§17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_runs: Option<u32>,
    /// Concurrent sandboxes allowed; defaults to 10 (§17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_sandboxes: Option<u32>,
}

impl Quotas {
    /// The concurrent-run quota, defaulting to 10 (§17).
    pub fn concurrent_runs(&self) -> u32 {
        self.concurrent_runs.unwrap_or(10)
    }

    /// The concurrent-sandbox quota, defaulting to 10 (§17).
    pub fn concurrent_sandboxes(&self) -> u32 {
        self.concurrent_sandboxes.unwrap_or(10)
    }
}

/// Monthly budget in US dollars (§6.1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Budget {
    /// Monthly spend ceiling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monthly_usd: Option<f64>,
}

/// Object storage location (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Storage {
    /// Bucket name.
    pub bucket: String,
}

/// Secret storage location (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Secrets {
    /// OpenBao KV path prefix for the org.
    pub openbao_path: String,
}

/// The org's Git host (§9.1).
///
/// The base URL every `git` grant of the org points its sidecar at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitConfig {
    /// GitLab base URL, e.g. `https://gitlab.home.shdr.ch`.
    pub base_url: Url,
}

/// How an inbound webhook is verified (§12.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum WebhookVerify {
    /// A shared token compared against a header.
    GitlabToken {
        /// OpenBao path of the secret.
        secret: String,
    },
    /// HMAC-SHA256 over the raw body.
    HmacSha256 {
        /// OpenBao path of the secret.
        secret: String,
    },
}

/// A declared webhook (§12.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Webhook {
    /// Webhook name, also the `ext.<name>` subject segment.
    pub name: String,
    /// Verification method.
    pub verify: WebhookVerify,
}

/// `Org` spec (§6.1); the resource is cluster-scoped.
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "Org",
    namespaced = false,
    status = "Status",
    shortname = "dorg"
)]
#[serde(rename_all = "camelCase")]
pub struct OrgSpec {
    /// Trusted OIDC issuers.
    pub issuers: Vec<Issuer>,
    /// Config and run namespaces.
    pub namespaces: Namespaces,
    /// Org-wide quotas.
    #[serde(default)]
    pub quotas: Quotas,
    /// Org-wide budget.
    #[serde(default)]
    pub budget: Budget,
    /// Object storage.
    pub storage: Storage,
    /// Secret storage.
    pub secrets: Secrets,
    /// Git host the org's `git` grants point at (§9.1).
    ///
    /// Optional; the server's configured GitLab base URL is the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<GitConfig>,
    /// Declared webhooks.
    #[serde(default)]
    pub webhooks: Vec<Webhook>,
}

/// `Project` spec (§6.1).
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "Project",
    namespaced = true,
    status = "Status",
    shortname = "dproj"
)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSpec {
    /// What the project is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Project quotas, overriding the org's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotas: Option<Quotas>,
    /// Project budget, overriding the org's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<Budget>,
}

/// Container resources for a run pod (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Resources {
    /// CPU request/limit, e.g. `1`.
    pub cpu: String,
    /// Memory request/limit, e.g. `2Gi`.
    pub memory: String,
    /// `/workspace` emptyDir size, e.g. `4Gi`.
    pub workspace: String,
}

/// A JSON Schema reference: a ConfigMap ref (P3) or an inline schema.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum SchemaRef {
    /// `configmap://<name>/<key>` in the agent's `org-<org>` namespace.
    Ref {
        /// The reference string.
        #[serde(rename = "$ref")]
        r#ref: String,
    },
    /// An inline JSON Schema object.
    Inline(Value),
}

impl SchemaRef {
    /// The ConfigMap name and key when this is a `configmap://` reference.
    pub fn config_map(&self) -> Option<(&str, &str)> {
        match self {
            SchemaRef::Ref { r#ref } => r#ref
                .strip_prefix("configmap://")
                .and_then(|rest| rest.split_once('/')),
            SchemaRef::Inline(_) => None,
        }
    }

    /// The inline schema, when this is not a reference.
    pub fn inline(&self) -> Option<&Value> {
        match self {
            SchemaRef::Inline(schema) => Some(schema),
            SchemaRef::Ref { .. } => None,
        }
    }
}

/// One operation an agent serves (§6.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OperationSpec {
    /// Operation name.
    pub name: OperationName,
    /// Input JSON Schema.
    pub input_schema: SchemaRef,
    /// Output JSON Schema.
    pub output_schema: SchemaRef,
    /// Operation deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<Duration>,
}

/// Which config bundle version an agent runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ConfigRef {
    /// Bundle name.
    pub bundle: String,
    /// Bundle version.
    pub version: u32,
}

/// A model grant declaration (§6.1, §9.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModelGrant {
    /// Models the key may call.
    pub models: Vec<String>,
    /// Maximum spend in US dollars.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_usd: Option<f64>,
}

/// Git repository access (§9.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GitAccess {
    /// Read-only: `git-receive-pack` is rejected.
    Read,
    /// Read and write.
    Write,
}

/// A git grant declaration (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GitGrant {
    /// `<group>/<project>` repository path.
    pub repo: String,
    /// Access level.
    pub access: GitAccess,
}

/// A reference to a secret in OpenBao.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SecretRef {
    /// OpenBao path.
    pub path: String,
    /// Key inside the secret.
    pub key: String,
}

/// The header an http grant injects (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct HeaderRef {
    /// Header name.
    pub name: String,
}

/// An http grant declaration (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HttpGrant {
    /// Upstream base URL.
    pub base_url: Url,
    /// Allowed path prefixes, percent-encoded.
    pub path_prefixes: Vec<String>,
    /// Secret holding the credential.
    pub secret: SecretRef,
    /// Header the credential is sent in.
    pub header: HeaderRef,
}

/// A grant an agent declares; exactly one of the variants is set (§6.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GrantSpec {
    /// Grant name; also the `DAIMYO_HTTP_<NAME>_URL` variable name.
    pub name: String,
    /// A LiteLLM virtual key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelGrant>,
    /// The org's GitLab bot token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<GitGrant>,
    /// A secret from OpenBao.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpGrant>,
}

/// A trigger starting runs from NATS events (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TriggerSpec {
    /// NATS subject to listen on.
    pub subject: String,
    /// CEL filter deciding whether to start a run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// Operation to run.
    pub operation: OperationName,
    /// CEL expression building the run input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
}

/// Which revision an endpoint routes to (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(with = "String")]
pub enum RevisionRef {
    /// The newest ready revision.
    Latest,
    /// A pinned revision.
    Pinned(RevisionId),
}

/// One named endpoint (§6.1, §15.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct EndpointSpec {
    /// Revision to route to.
    pub revision: RevisionRef,
    /// Share of new runs routed here (0–100), for canaries (§15.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u8>,
}

/// `Agent` spec (§6.1).
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "Agent",
    namespaced = true,
    status = "Status",
    shortname = "dagent"
)]
#[serde(rename_all = "camelCase")]
pub struct AgentSpec {
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// What the agent does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Contract version, e.g. `v1`.
    pub contract: String,
    /// Container image, by digest once ready (§6.2).
    pub image: String,
    /// Container resources.
    pub resources: Resources,
    /// Operations the agent serves.
    pub operations: Vec<OperationSpec>,
    /// Config bundle to run.
    pub config: ConfigRef,
    /// Grants the agent may request.
    #[serde(default)]
    pub grants: Vec<GrantSpec>,
    /// Sandbox classes the agent may request.
    #[serde(default)]
    pub sandboxes: Vec<String>,
    /// Operations of other agents this agent may call.
    #[serde(default)]
    pub calls: Vec<String>,
    /// Event triggers.
    #[serde(default)]
    pub triggers: Vec<TriggerSpec>,
    /// Named endpoints.
    #[serde(default)]
    pub endpoints: BTreeMap<String, EndpointSpec>,
}

/// One version of a config bundle (P2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BundleVersion {
    /// Version number, starting at 1.
    pub version: u32,
    /// The bundle contents.
    pub contents: Value,
}

/// `ConfigBundle` spec: append-only versions (P2).
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "ConfigBundle",
    namespaced = true,
    status = "Status",
    shortname = "dbundle"
)]
#[serde(rename_all = "camelCase")]
pub struct ConfigBundleSpec {
    /// Every published version, oldest first.
    pub versions: Vec<BundleVersion>,
}

/// `SandboxClass` spec (S1): the image, resources and TTLs of one sandbox class.
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "SandboxClass",
    namespaced = true,
    status = "Status",
    shortname = "dsbox"
)]
#[serde(rename_all = "camelCase")]
pub struct SandboxClassSpec {
    /// Container image, pinned to a digest (`name@sha256:<hex>`).
    pub image: String,
    /// CPU, memory and `/workspace` size for the sandbox pod.
    pub resources: Resources,
    /// TTL applied when a caller omits one.
    pub default_ttl: Duration,
    /// The longest TTL a caller may request.
    pub max_ttl: Duration,
}

impl SandboxClassSpec {
    /// Whether `image` is pinned to a sha256 digest, the readiness rule for a class.
    pub fn image_is_digest(&self) -> bool {
        let Some((_, digest)) = self.image.rsplit_once("@sha256:") else {
            return false;
        };
        !digest.is_empty() && digest.bytes().all(|b| b.is_ascii_hexdigit())
    }
}

/// Returns the `org-<org>` namespace an org's configuration lives in (§6.1).
pub fn config_namespace(org: &OrgName) -> String {
    format!("org-{org}")
}

/// Returns the `<org>-runs` namespace run pods are created in (§6.1).
pub fn runs_namespace(org: &OrgName) -> String {
    format!("{org}-runs")
}

/// Returns the resource labels Daimyo applies to every object it creates.
pub fn labels(
    org: &OrgName,
    project: Option<&ProjectName>,
    agent: Option<&AgentName>,
) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    labels.insert(format!("{GROUP}/org"), org.to_string());
    if let Some(project) = project {
        labels.insert(format!("{GROUP}/project"), project.to_string());
    }
    if let Some(agent) = agent {
        labels.insert(format!("{GROUP}/agent"), agent.to_string());
    }
    labels
}

impl schemars::JsonSchema for Duration {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("Duration")
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[0-9]+(s|m|h|d)$",
            "description": "A Kubernetes-style duration such as 45m or 2h."
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn duration_parses_and_renders_kubernetes_style() {
        assert_eq!(Duration::parse("45m").unwrap().as_secs(), 2700);
        assert_eq!(Duration::parse("2h").unwrap().as_secs(), 7200);
        assert_eq!(Duration::parse("90s").unwrap().as_secs(), 90);
        assert_eq!(Duration::parse("1d").unwrap().as_secs(), 86_400);
        assert_eq!(Duration::parse("45m").unwrap().to_string(), "45m");
        assert_eq!(Duration::parse("3600s").unwrap().to_string(), "1h");
        assert!(Duration::parse("45").is_err());
        assert!(Duration::parse("m").is_err());
        assert!(Duration::parse("45w").is_err());
    }

    #[test]
    fn agent_spec_parses_the_spec_example() {
        let yaml = serde_json::json!({
            "project": "marrow",
            "description": "Writes and revises product kits in plan-artifacts.",
            "contract": "v1",
            "image": "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f",
            "resources": { "cpu": "1", "memory": "2Gi", "workspace": "4Gi" },
            "operations": [
                {
                    "name": "shape",
                    "inputSchema": { "$ref": "configmap://marrow-schemas/shape.input.json" },
                    "outputSchema": { "$ref": "configmap://marrow-schemas/shape.output.json" },
                    "deadline": "45m"
                }
            ],
            "config": { "bundle": "marrow", "version": 7 },
            "grants": [
                { "name": "models", "model": { "models": ["marrow-author"], "budgetUsd": 5.0 } },
                { "name": "plan-artifacts", "git": { "repo": "seven30/plan-artifacts", "access": "write" } }
            ],
            "sandboxes": [],
            "calls": [],
            "triggers": [
                {
                    "subject": "daimyo.seven30.ext.gitlab",
                    "filter": "event.data.object_kind == \"push\"",
                    "operation": "revise",
                    "input": "{\"commit\": event.data.after}"
                }
            ],
            "endpoints": { "stable": { "revision": "latest" } }
        });
        let spec: AgentSpec = serde_json::from_value(yaml).unwrap();
        assert_eq!(spec.project.as_str(), "marrow");
        assert_eq!(spec.operations[0].name.as_str(), "shape");
        assert_eq!(spec.operations[0].deadline.unwrap().as_secs(), 2700);
        assert_eq!(
            spec.operations[0].input_schema.config_map(),
            Some(("marrow-schemas", "shape.input.json"))
        );
        assert_eq!(spec.config.version, 7);
        assert_eq!(spec.grants[0].model.as_ref().unwrap().budget_usd, Some(5.0));
        assert_eq!(
            spec.grants[1].git.as_ref().unwrap().access,
            GitAccess::Write
        );
        assert_eq!(spec.endpoints["stable"].revision, RevisionRef::Latest);
        // camelCase round-trip is stable.
        let rendered = serde_json::to_value(&spec).unwrap();
        assert_eq!(rendered["resources"]["workspace"], "4Gi");
        assert_eq!(
            rendered["operations"][0]["inputSchema"]["$ref"],
            "configmap://marrow-schemas/shape.input.json"
        );
    }

    #[test]
    fn org_spec_parses_the_spec_example() {
        let spec: OrgSpec = serde_json::from_value(json!({
            "issuers": [
                {
                    "issuer": "https://auth.shdr.ch/realms/seven30",
                    "audiences": ["daimyo"],
                    "principal": { "claim": "preferred_username", "prefix": "user:" },
                    "groups": { "claim": "groups" }
                },
                {
                    "issuer": "https://gitlab.home.shdr.ch",
                    "audiences": ["daimyo"],
                    "principal": { "claim": "project_path", "prefix": "ci:" }
                }
            ],
            "namespaces": { "config": "org-seven30", "runs": "seven30-runs" },
            "quotas": { "concurrentRuns": 10, "concurrentSandboxes": 10 },
            "budget": { "monthlyUsd": 500.0 },
            "storage": { "bucket": "daimyo-seven30" },
            "secrets": { "openbaoPath": "orgs/seven30" },
            "git": { "baseUrl": "https://gitlab.home.shdr.ch" },
            "webhooks": [
                { "name": "gitlab", "verify": { "gitlabToken": { "secret": "orgs/seven30/webhooks/gitlab" } } },
                { "name": "ci", "verify": { "hmacSha256": { "secret": "orgs/seven30/webhooks/ci" } } }
            ]
        }))
        .unwrap();
        assert_eq!(spec.issuers.len(), 2);
        assert_eq!(spec.issuers[0].principal.prefix, "user:");
        assert_eq!(spec.namespaces.runs, "seven30-runs");
        assert_eq!(spec.quotas.concurrent_runs(), 10);
        assert_eq!(spec.budget.monthly_usd, Some(500.0));
        assert_eq!(
            spec.git.as_ref().unwrap().base_url.as_str(),
            "https://gitlab.home.shdr.ch/"
        );
        assert!(matches!(
            spec.webhooks[1].verify,
            WebhookVerify::HmacSha256 { .. }
        ));
    }

    #[test]
    fn org_spec_git_is_optional() {
        let spec: OrgSpec = serde_json::from_value(json!({
            "issuers": [],
            "namespaces": { "config": "org-seven30", "runs": "seven30-runs" },
            "storage": { "bucket": "daimyo-seven30" },
            "secrets": { "openbaoPath": "orgs/seven30" }
        }))
        .unwrap();
        assert!(spec.git.is_none());
        let rendered = serde_json::to_value(&spec).unwrap();
        assert!(rendered["git"].is_null(), "git must be omitted when unset");
    }

    #[test]
    fn config_bundle_is_append_only_versions() {
        let spec: ConfigBundleSpec = serde_json::from_value(json!({
            "versions": [
                { "version": 1, "contents": { "prompt": "one" } },
                { "version": 2, "contents": { "prompt": "two" } }
            ]
        }))
        .unwrap();
        assert_eq!(spec.versions.len(), 2);
        assert_eq!(spec.versions[1].contents["prompt"], "two");
    }

    #[test]
    fn namespaces_and_labels_follow_the_convention() {
        let org = OrgName::new("seven30").unwrap();
        let project = ProjectName::new("marrow").unwrap();
        let agent = AgentName::new("marrow").unwrap();
        assert_eq!(config_namespace(&org), "org-seven30");
        assert_eq!(runs_namespace(&org), "seven30-runs");
        let labels = labels(&org, Some(&project), Some(&agent));
        assert_eq!(labels["daimyo.shdr.ch/org"], "seven30");
        assert_eq!(labels["daimyo.shdr.ch/project"], "marrow");
        assert_eq!(labels["daimyo.shdr.ch/agent"], "marrow");
    }

    #[test]
    fn conditions_replace_by_type() {
        let mut status = Status::default();
        status.set(Condition::new(
            "Ready",
            "False",
            "SchemaInvalid",
            "bad schema",
        ));
        status.set(Condition::new("Ready", "True", "Compiled", "ok"));
        assert_eq!(status.conditions.len(), 1);
        assert_eq!(status.get("Ready").unwrap().status, "True");
        let json = serde_json::to_value(&status).unwrap();
        assert!(json["conditions"][0]["lastTransitionTime"].is_string());
    }

    #[test]
    fn sandbox_class_parses_and_requires_a_digest() {
        let spec: SandboxClassSpec = serde_json::from_value(json!({
            "image": "registry.example/daimyo/shell@sha256:abcd",
            "resources": { "cpu": "500m", "memory": "1Gi", "workspace": "2Gi" },
            "defaultTtl": "1h",
            "maxTtl": "24h"
        }))
        .unwrap();
        assert!(spec.image_is_digest());
        assert_eq!(spec.default_ttl.as_secs(), 3600);
        assert_eq!(spec.max_ttl.as_secs(), 86_400);
        assert!(
            !SandboxClassSpec {
                image: "registry.example/daimyo/shell:latest".to_owned(),
                ..spec
            }
            .image_is_digest()
        );
    }
}
