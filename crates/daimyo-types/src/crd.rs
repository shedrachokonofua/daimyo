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
use crate::quantity;
use crate::tool_files::McpFileRule;
use crate::tool_policy::{HarnessTool, McpTool, ToolPolicyEntry};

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
            "s" => Some(number),
            "m" => number.checked_mul(60),
            "h" => number.checked_mul(3600),
            "d" => number.checked_mul(86_400),
            other => return Err(format!("duration {value:?} has unknown unit {other:?}")),
        }
        .ok_or_else(|| format!("duration {value:?} overflows"))?;
        Ok(Self(StdDuration::from_secs(seconds)))
    }

    /// Builds a duration from whole seconds.
    pub const fn from_secs(secs: u64) -> Self {
        Self(StdDuration::from_secs(secs))
    }

    /// The duration as a standard-library [`StdDuration`].
    pub const fn to_std(&self) -> StdDuration {
        self.0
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
    /// The `metadata.generation` this condition was computed from. Only
    /// conditions that name their generation carry it: on an `Agent`,
    /// `Compiled` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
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
            observed_generation: None,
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
            existing.observed_generation = condition.observed_generation;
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
#[serde(rename_all = "camelCase")]
pub struct Issuer {
    /// The issuer URL, matched against the token's `iss`.
    pub issuer: Url,
    /// Accepted `aud` values.
    pub audiences: Vec<String>,
    /// How the principal id is derived (P1).
    pub principal: PrincipalMapping,
    /// Exact or glob claim values the token must carry to authenticate for
    /// this org (`*` and `?` wildcards; e.g. a shared GitLab issuer requires
    /// `namespace_path: "seven30*"`). When the token's claim is an array of
    /// strings (e.g. `groups`), the entry matches if any element matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_claims: Option<BTreeMap<String, String>>,
    /// Optional group claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups: Option<GroupsMapping>,
}

/// The namespaces an org's resources live in (§6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Namespaces {
    /// Namespace holding the org's CRDs and schema ConfigMaps.
    pub config: String,
    /// Namespace task pods are created in.
    pub tasks: String,
}

/// Concurrency quotas (§17).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Quotas {
    /// Concurrent tasks allowed; defaults to 10 (§17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_tasks: Option<u32>,
    /// Concurrent sandboxes allowed; defaults to 10 (§17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_sandboxes: Option<u32>,
    /// Concurrent hot sessions allowed; defaults to 5 (§17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_sessions: Option<u32>,
}

impl Quotas {
    /// The concurrent-task quota, defaulting to 10 (§17).
    pub fn concurrent_tasks(&self) -> u32 {
        self.concurrent_tasks.unwrap_or(10)
    }

    /// The concurrent-sandbox quota, defaulting to 10 (§17).
    pub fn concurrent_sandboxes(&self) -> u32 {
        self.concurrent_sandboxes.unwrap_or(10)
    }

    /// The concurrent-hot-session quota, defaulting to 5 (§17).
    pub fn concurrent_sessions(&self) -> u32 {
        self.concurrent_sessions.unwrap_or(5)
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

/// How the broker authenticates the org's GitLab grants.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum GitIdentityMode {
    /// Use the org's shared GitLab token (the backwards-compatible default).
    #[default]
    OrgToken,
    /// Reconcile an agent user and mint a revocable token for each task.
    PerAgent,
}

/// The org's Git host (§9.1).
///
/// The base URL every `git` grant of the org points its sidecar at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitConfig {
    /// GitLab base URL override; absent uses the server's configured host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<Url>,
    /// Authentication mode; absent preserves the org's shared-token behavior.
    #[serde(default)]
    pub identity: GitIdentityMode,
    /// Permitted repository patterns; empty allows any valid pattern.
    #[serde(default)]
    pub allowed_repos: Vec<String>,
    /// The author and committer of every commit the org's agents make, set as
    /// `GIT_AUTHOR_*` and `GIT_COMMITTER_*` on their pods, in both identity
    /// modes; an agent's own `git.author` overrides it. Absent, a `perAgent`
    /// org's agents commit as their GitLab user and an `orgToken` org's
    /// agents' own git config decides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<GitAuthor>,
}

/// A git author: the name and email a commit records.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitAuthor {
    /// `user.name` of every commit.
    pub name: String,
    /// `user.email` of every commit.
    pub email: String,
}

/// ServiceAccounts the org's agents may use in `<org>-tasks` (§9.1).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KubernetesConfig {
    /// Explicit allowlist; empty permits no Kubernetes grants.
    #[serde(default)]
    pub service_accounts: Vec<String>,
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
    /// HMAC-SHA256 over the signed timestamp and the raw body (§12.4).
    #[serde(rename_all = "camelCase")]
    HmacSha256 {
        /// OpenBao path of the secret.
        secret: String,
        /// Header carrying the signature (default `"x-daimyo-signature"`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        header: Option<String>,
        /// Header carrying the Unix-second timestamp (default `"x-daimyo-timestamp"`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timestamp_header: Option<String>,
        /// Separator between the timestamp and raw body before hashing (default `"."`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        separator: Option<String>,
        /// Prefix stripped from the signature header before hex decoding (default `"sha256="`; `""` for raw hex).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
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
    /// Config and task namespaces.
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
    /// Allowed Kubernetes identities; absent permits no Kubernetes grants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kubernetes: Option<KubernetesConfig>,
    /// Declared webhooks.
    #[serde(default)]
    pub webhooks: Vec<Webhook>,
    /// Org-wide tool permission policies (§9.4): entries over built-in
    /// group names (`bash`, `files`, `web`) and MCP tool names, combined
    /// with each agent's own entries on the more restrictive decision.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_policies: Vec<ToolPolicyEntry>,
    /// Hosts external agents may access through HTTP and MCP grants.
    #[serde(default)]
    pub external_agents: ExternalAgentsSpec,
    /// Audiences a workload token may be exchanged between at the org's
    /// token endpoint (§7.6). Absent or empty refuses every exchange.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub token_exchange: Vec<TokenExchangeRule>,
    /// The org's model-gateway settings (§9.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub litellm: Option<OrgLitellm>,
    /// Places the org's projects share, by group name: how much of something
    /// may go on at once.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub lease_groups: BTreeMap<String, LeaseGroup>,
}

/// One group of places the org owns (`Org.spec.leaseGroups`).
///
/// Whoever asks names the group only; the rules are the org's. They may change
/// while places are held and waited for. A smaller capacity stops nobody: no
/// place is given out until fewer are in use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LeaseGroup {
    /// Places anyone matching this group may take. At `0` the group is paused and nothing new starts.
    pub capacity: u32,
    /// The projects that may use it.
    pub projects: Vec<String>,
    /// Turn agents matched by this group. Empty matches any agent in `projects` (catch-all).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<String>,
    /// Turn operations matched by this group. Empty matches any operation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operations: Vec<String>,
    /// Turn operations served first within the shared capacity, after overdue work.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preferred_operations: Vec<String>,
    /// What takes and ends a place.
    #[serde(default, skip_serializing_if = "LeaseLifetime::is_explicit")]
    pub lifetime: LeaseLifetime,
    /// Who has waited this long goes next, whatever its priority; `1d` when
    /// absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overdue_after: Option<Duration>,
}

/// What takes and ends a place in a [`LeaseGroup`].
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum LeaseLifetime {
    /// An app asks for it and gives it back. It counts until then.
    #[default]
    Explicit,
    /// Every matching agent turn of the group's projects takes one before it
    /// starts, without asking, and gives it back when it ends. Nobody else may.
    Turn,
}

impl LeaseLifetime {
    fn is_explicit(&self) -> bool {
        *self == Self::Explicit
    }
}

impl LeaseGroup {
    /// What decides who is next.
    pub fn rules(&self) -> daimyo_kernel::lease::Rules {
        let places = |n: u32| usize::try_from(n).unwrap_or(usize::MAX);
        daimyo_kernel::lease::Rules {
            capacity: places(self.capacity),
            overdue: self.overdue_after.map_or(24 * 60 * 60, |d| {
                i64::try_from(d.as_secs()).unwrap_or(i64::MAX)
            }),
        }
    }
}

/// Why `Org.spec.leaseGroups` cannot be applied as written: a group name that
/// is not a DNS label, invalid turn-only selectors, or two turn groups claiming
/// the exact same `(project, agent, operation)` scope.
pub fn validate_lease_groups(groups: &BTreeMap<String, LeaseGroup>) -> Vec<String> {
    let mut problems = Vec::new();
    let mut limited: BTreeMap<(&str, Option<&str>, Option<&str>), &str> = BTreeMap::new();
    for (name, group) in groups {
        if name.parse::<crate::ids::ProjectName>().is_err() {
            problems.push(format!("leaseGroups.{name}: the name is not a DNS label"));
        }
        if !group.agents.is_empty()
            && (group.lifetime != LeaseLifetime::Turn
                || group.agents.iter().any(|a| a.trim().is_empty()))
        {
            problems.push(format!(
                "leaseGroups.{name}: agents require turn lifetime and nonempty names"
            ));
        }
        if !group.operations.is_empty()
            && (group.lifetime != LeaseLifetime::Turn
                || group.operations.iter().any(|op| op.trim().is_empty()))
        {
            problems.push(format!(
                "leaseGroups.{name}: operations require turn lifetime and nonempty names"
            ));
        }
        if !group.preferred_operations.is_empty()
            && (group.lifetime != LeaseLifetime::Turn
                || group
                    .preferred_operations
                    .iter()
                    .any(|op| op.trim().is_empty()))
        {
            problems.push(format!(
                "leaseGroups.{name}: preferredOperations require turn lifetime and nonempty names"
            ));
        }
        if group.lifetime == LeaseLifetime::Turn {
            let agents: Vec<Option<&str>> = if group.agents.is_empty() {
                vec![None]
            } else {
                group.agents.iter().map(|a| Some(a.as_str())).collect()
            };
            let ops: Vec<Option<&str>> = if group.operations.is_empty() {
                vec![None]
            } else {
                group.operations.iter().map(|o| Some(o.as_str())).collect()
            };
            for project in &group.projects {
                for &agent in &agents {
                    for &op in &ops {
                        if let Some(other) = limited.insert((project, agent, op), name) {
                            problems.push(format!(
                                "leaseGroups.{name}: the turns of project {project} (agent={}, operation={}) are already in {other}",
                                agent.unwrap_or("*"),
                                op.unwrap_or("*"),
                            ));
                        }
                    }
                }
            }
        }
    }
    problems
}

/// How the org's model keys are minted at LiteLLM (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OrgLitellm {
    /// LiteLLM team every model key minted for this org's workloads joins; the
    /// team's model list bounds what the key can reach. Absent: keys join no
    /// team.
    pub team: String,
}

/// The audience of the Daimyo API's own workload tokens (§7.2). No token is
/// ever exchanged into it.
pub const DAIMYO_AUDIENCE: &str = "daimyo";

/// One token-exchange permission (§7.6): a workload token addressed to
/// `from` may be exchanged for a token of the same workload addressed to one
/// of `to`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TokenExchangeRule {
    /// The `aud` of the token that is presented.
    pub from: String,
    /// The audiences a token may be issued for. Never `daimyo`.
    pub to: Vec<String>,
}

impl TokenExchangeRule {
    /// Why this rule is not one the token endpoint honours: an empty `from`,
    /// an empty `to`, an empty audience in `to`, or `daimyo` in `to` (an
    /// exchange never yields Daimyo API authority).
    pub fn validate(&self) -> Result<(), String> {
        if self.from.is_empty() {
            return Err("`from` is empty".to_owned());
        }
        if self.to.is_empty() {
            return Err("`to` is empty".to_owned());
        }
        if self.to.iter().any(String::is_empty) {
            return Err("`to` names an empty audience".to_owned());
        }
        if self.to.iter().any(|audience| audience == DAIMYO_AUDIENCE) {
            return Err(format!(
                "`to` names `{DAIMYO_AUDIENCE}`: a token is never exchanged for the Daimyo API's audience"
            ));
        }
        Ok(())
    }

    /// Whether this rule lets a token addressed to `from` be exchanged for
    /// one addressed to `audience`. A rule that fails [`Self::validate`]
    /// permits nothing.
    pub fn permits(&self, from: &str, audience: &str) -> bool {
        self.validate().is_ok() && self.from == from && self.to.iter().any(|to| to == audience)
    }
}

/// Org policy for grants held by external-model agents.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExternalAgentsSpec {
    /// Exact URL hosts allowed for HTTP and MCP grants; empty permits none.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
}

/// Whether an agent may receive personal capabilities.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum AgentTrust {
    /// Personal agents, with the ordinary org authorization policy.
    #[default]
    Private,
    /// External-model agents, restricted to non-personal grants and their task.
    External,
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

/// CPU and memory requests, each defaulting to the matching limit in
/// [`Resources`] when absent.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ResourceRequests {
    /// CPU request, e.g. `250m`. Defaults to the `cpu` limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    /// Memory request, e.g. `1Gi`. Defaults to the `memory` limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
}

/// Container resources for a task pod (§6.1).
///
/// `cpu` and `memory` are the container's limits; `requests` asks the
/// scheduler to reserve less, each request defaulting to its limit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Resources {
    /// CPU limit, e.g. `1`. Also the CPU request when `requests.cpu` is absent.
    pub cpu: String,
    /// Memory limit, e.g. `2Gi`. Also the memory request when `requests.memory` is absent.
    pub memory: String,
    /// `/workspace` emptyDir size, e.g. `4Gi`.
    pub workspace: String,
    /// CPU and memory requests, each defaulting to its limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests: Option<ResourceRequests>,
}

impl Default for Resources {
    /// One CPU, 2Gi of memory and the §17 default 2Gi workspace; no separate
    /// requests, so both requests default to the limits.
    fn default() -> Self {
        Self {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "2Gi".to_owned(),
            requests: None,
        }
    }
}

impl Resources {
    /// The CPU request: `requests.cpu` when set, else the `cpu` limit.
    pub fn cpu_request(&self) -> &str {
        self.requests
            .as_ref()
            .and_then(|requests| requests.cpu.as_deref())
            .unwrap_or(&self.cpu)
    }

    /// The memory request: `requests.memory` when set, else the `memory` limit.
    pub fn memory_request(&self) -> &str {
        self.requests
            .as_ref()
            .and_then(|requests| requests.memory.as_deref())
            .unwrap_or(&self.memory)
    }

    /// Refuses a request above its limit, or a request or limit that is not a
    /// valid Kubernetes resource quantity.
    ///
    /// A field absent from `requests` takes its limit and needs no check.
    pub fn validate(&self) -> Result<(), String> {
        let Some(requests) = &self.requests else {
            return Ok(());
        };
        for (name, request, limit) in [
            ("cpu", requests.cpu.as_deref(), self.cpu.as_str()),
            ("memory", requests.memory.as_deref(), self.memory.as_str()),
        ] {
            let Some(request) = request else {
                continue;
            };
            let requested = quantity::value(request).ok_or_else(|| {
                format!(
                    "resources.requests.{name} {request:?} is not a Kubernetes resource quantity"
                )
            })?;
            let allowed = quantity::value(limit).ok_or_else(|| {
                format!("resources.{name} {limit:?} is not a Kubernetes resource quantity")
            })?;
            if requested > allowed {
                return Err(format!(
                    "resources.requests.{name} {request} exceeds resources.{name} {limit}"
                ));
            }
        }
        Ok(())
    }
}

/// A JSON Schema reference: a ConfigMap ref (P3) or an inline schema.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SchemaRef {
    /// `configmap://<name>/<key>` in the agent's `org-<org>` namespace.
    Ref {
        /// The reference string.
        #[serde(rename = "$ref")]
        r#ref: String,
    },
    /// An inline JSON Schema object.
    Inline(FreeformJson),
}

impl schemars::JsonSchema for SchemaRef {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("SchemaRef")
    }

    /// Structural-schema-safe shape: an object with an optional `$ref`
    /// string plus arbitrary inline-schema members. The derived `anyOf`
    /// placed `x-kubernetes-preserve-unknown-fields` on the variant itself,
    /// which the apiserver forbids, and `type: object` alone prunes unknown
    /// members; the controller owns inline-schema validation (P3, §6.2).
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "description": "A JSON Schema reference: `{\"$ref\": \"configmap://<name>/<key>\"}` or an inline schema object.",
            "properties": {
                "$ref": {
                    "type": "string",
                    "description": "The reference string.",
                },
            },
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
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

/// Per-operation harness overrides (`Agent.spec.operations[].harness`).
///
/// Overrides the agent-level [`HarnessSpec`] for one operation; unset fields
/// inherit from `Agent.spec.harness`. Invalid on image agents.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OperationHarnessOverride {
    /// Model alias resolved by the agent's model grant (LiteLLM).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Optional reasoning effort passed to the model provider (currently
    /// supported by `molecule`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Optional sampling temperature forwarded to the model provider
    /// (`0.0..=2.0`; currently supported by `molecule`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// Maximum agent turns for this operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<u32>,
    /// Maximum turns per child agent; unset uses the Molecule default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub child_max_turns: Option<u32>,
    /// Maximum structured-answer repair attempts; unset uses the Molecule default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub answer_repair_attempts: Option<u32>,
    /// Identical failures before stopping; unset uses the Molecule default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub max_identical_failures: Option<u32>,
    /// Skills override for this operation: directories under `skills/` in the
    /// pinned ConfigBundle version. When present, narrows/replaces the
    /// agent-level `harness.skills` for this operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<String>>,
    /// Operation-specific system instructions appended after the agent-level
    /// `harness.systemPrompt` so the shared prefix remains cache-friendly while
    /// avoiding cross-operation instruction bloat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
}

impl OperationHarnessOverride {
    /// Whether no override field is set.
    pub fn is_empty(&self) -> bool {
        self.model.is_none()
            && self.reasoning_effort.is_none()
            && self.temperature.is_none()
            && self.max_turns.is_none()
            && self.child_max_turns.is_none()
            && self.answer_repair_attempts.is_none()
            && self.max_identical_failures.is_none()
            && self.skills.is_none()
            && self.system_prompt.is_none()
    }
}

/// One operation an agent serves (§6.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OperationSpec {
    /// Operation name.
    pub name: OperationName,
    /// Input JSON Schema; required for image agents, defaulted for harness
    /// agents (§6.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<SchemaRef>,
    /// Output JSON Schema; required for image agents. On a harness agent it
    /// makes the harness finish with a JSON object matching it (§6.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<SchemaRef>,
    /// Operation deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<Duration>,
    /// Harness agents only: CEL over `input` producing the prompt (§6.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_template: Option<String>,
    /// Harness agents only: static per-operation overrides for model,
    /// reasoning effort, temperature, max turns, and skills.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<OperationHarnessOverride>,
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
    /// Use the server-configured model gateway instead of LiteLLM.
    ///
    /// When true, the host authenticates with a Daimyo task token carrying an
    /// `allowance` claim, sends one request per logical model call without
    /// retry, fallback, cooldown or replay, and returns gateway errors unchanged.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub gateway: bool,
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

/// A git grant declaration (§9.1, decision 137).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitGrant {
    /// Exact repository path or namespace pattern (`so/sub/*` includes subgroups).
    pub repo: String,
    /// Access level.
    pub access: GitAccess,
    /// Optional write ref allowlist: fully qualified literal refs or a single
    /// terminal `/*` after a non-empty namespace. Write-only; requires an
    /// exact repository path (no repo wildcard).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refs: Option<Vec<String>>,
    /// Optional exact old commit SHA required on compare-and-update pushes for
    /// a single literal ref (adopted MR author branches).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_old_sha: Option<String>,
    /// Require fast-forward updates on the scoped ref.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fast_forward_only: bool,
    /// Whether Git push options (`push-options` capability on
    /// `git-receive-pack`) are permitted. Defaults to allowed when omitted or
    /// `true`; set to `false` to refuse pushes requesting `push-options`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_push_options: Option<bool>,
}

impl GitGrant {
    /// Validates repository pattern, write ref scoping, and adopted-branch constraints.
    pub fn validate(&self) -> Result<crate::git_pattern::RepoPattern, String> {
        let repo_pattern = crate::git_pattern::RepoPattern::parse(&self.repo)?;
        if let Some(refs) = &self.refs {
            if self.access != GitAccess::Write {
                return Err("git grant refs is only permitted with write access".to_owned());
            }
            if refs.is_empty() {
                return Err("git grant refs must not be empty".to_owned());
            }
            if repo_pattern.is_wildcard() {
                return Err(
                    "git grant refs cannot be combined with a wildcard repository pattern"
                        .to_owned(),
                );
            }
            let mut parsed: Vec<(&str, crate::git_pattern::RefPattern)> =
                Vec::with_capacity(refs.len());
            for raw in refs {
                let pat = crate::git_pattern::RefPattern::parse(raw)?;
                for (prev_raw, prev_pat) in &parsed {
                    if pat.overlaps(prev_pat) {
                        return Err(format!(
                            "ambiguous overlapping git ref entries {prev_raw:?} and {raw:?}"
                        ));
                    }
                }
                parsed.push((raw.as_str(), pat));
            }
        }
        if let Some(sha) = &self.expected_old_sha {
            if self.access != GitAccess::Write {
                return Err("git grant expectedOldSha requires write access".to_owned());
            }
            crate::git_pattern::validate_expected_old_sha(sha)?;
            let Some(refs) = &self.refs else {
                return Err(
                    "git grant expectedOldSha requires refs with a single literal ref".to_owned(),
                );
            };
            if refs.len() != 1
                || !crate::git_pattern::RefPattern::parse(&refs[0])
                    .is_ok_and(|pattern| pattern.is_literal())
            {
                return Err(
                    "git grant expectedOldSha requires exactly one literal ref in refs".to_owned(),
                );
            }
        }
        if self.allow_push_options.is_some() && self.access != GitAccess::Write {
            return Err("git grant allowPushOptions requires write access".to_owned());
        }
        if self.fast_forward_only {
            return Err(
                "git grant fastForwardOnly=true is declined: commit ancestry cannot be enforced by the Git HTTP proxy without provider-side enforcement"
                    .to_owned(),
            );
        }
        Ok(repo_pattern)
    }
}

/// A reference to a secret in OpenBao.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SecretRef {
    /// OpenBao path.
    pub path: String,
    /// Key inside the secret.
    pub key: String,
}

impl SecretRef {
    /// Checks that the path names a secret under the org's OpenBao prefix,
    /// `Org.spec.secrets.openbaoPath` (§7.5, §9.1).
    ///
    /// The path must be relative and normalized: no leading `/`, no empty,
    /// `.` or `..` segment, and none of `%`, `\`, `?`, `#` or whitespace,
    /// which a URL join could reinterpret. The error names the path and why
    /// it is refused.
    pub fn check_in_org(&self, org_prefix: &str) -> Result<(), String> {
        let path = self.path.as_str();
        if path.starts_with('/') {
            return Err(format!("secret path {path:?} must not start with /"));
        }
        if path
            .chars()
            .any(|c| matches!(c, '%' | '\\' | '?' | '#') || c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "secret path {path:?} contains a character that is not allowed"
            ));
        }
        if path
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
        {
            return Err(format!(
                "secret path {path:?} has an empty, . or .. segment"
            ));
        }
        let prefix = org_prefix.trim_matches('/');
        let inside = !prefix.is_empty()
            && path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'));
        if !inside {
            return Err(format!(
                "secret path {path:?} is outside the org's OpenBao path {prefix}/"
            ));
        }
        Ok(())
    }
}

/// The header a grant's credential is injected in (§9.1), shared by the
/// `http` and `mcp` grants.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct HeaderRef {
    /// Header name.
    pub name: String,
}

/// How an `http` or `mcp` grant authenticates to its upstream (§9.1): a
/// static secret from OpenBao, a task token with the upstream as `aud`, the
/// agent's own GitLab token, or an OAuth 2.0 `client_credentials` exchange
/// (on workflow `call` grants). A grant without `auth` reaches an upstream
/// that takes no client auth with no credential.
///
/// Externally tagged (`auth: {secret: {...}}`, `auth: {taskToken: {...}}`,
/// `auth: {gitlab: {}}`, or `auth: {oauth2ClientCredentials: {...}}`) so the
/// CRD schema stays structural.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum GrantAuth {
    /// A secret from OpenBao, sent in the configured header.
    Secret {
        /// OpenBao path and key holding the credential.
        secret: SecretRef,
        /// Header the credential is sent in.
        header: HeaderRef,
        /// Prefix prepended to the secret, e.g. `Bearer` (§9.1).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
    },
    /// A task token with the configured `aud`, for upstreams that trust
    /// Daimyo's org issuer (§7.2). Sent as `Authorization: Bearer <token>`.
    TaskToken {
        /// Audience the task token is minted for.
        audience: String,
    },
    /// The task's per-task PAT of the agent's GitLab user, with `read_api`
    /// added to its scopes, for the GitLab REST API (§9.1). Sent as
    /// `Authorization: Bearer <token>`. Needs the org's `git.identity:
    /// perAgent`, and the grant's upstream must be the server's GitLab host.
    Gitlab {},
    /// OAuth 2.0 `client_credentials` token exchange (RFC 6749 §4.4),
    /// supported on workflow `call` step grants. Exchanges `clientId` and the
    /// OpenBao-backed `clientSecret` at `tokenUrl` and sends
    /// `Authorization: Bearer <access_token>`.
    #[serde(rename = "oauth2ClientCredentials", rename_all = "camelCase")]
    OAuth2ClientCredentials {
        /// OAuth 2.0 token endpoint URL.
        token_url: Url,
        /// OAuth 2.0 client identifier.
        client_id: String,
        /// OpenBao path and key holding the OAuth 2.0 client secret.
        client_secret: SecretRef,
        /// Optional space-delimited OAuth 2.0 scope string.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
}

/// An http grant declaration (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HttpGrant {
    /// Upstream base URL.
    pub base_url: Url,
    /// Allowed path prefixes, percent-encoded.
    pub path_prefixes: Vec<String>,
    /// How the sidecar authenticates to the upstream; absent for an
    /// upstream without client auth (reachable only through network
    /// policy), which the sidecar reaches with no credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<GrantAuth>,
    /// An internal grant exists only to carry the file rules of the agent's
    /// `mcp` grants (§9.6): the agent gets no `DAIMYO_HTTP_<NAME>_URL` for
    /// it and the sidecar's http port does not serve it, so its upstream and
    /// credential are reached only through a policy-gated tool call.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub internal: bool,
}

/// An mcp grant declaration (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpGrant {
    /// Allow the harness to start if this server cannot be discovered.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub optional: bool,
    /// List this server's tools by signature instead of sending every full
    /// schema in every model request. Each tool stays granted and callable.
    /// Only the Molecule runner reads this; other harnesses list as before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub on_demand: bool,
    /// Upstream Streamable HTTP URL of the MCP server.
    pub url: Url,
    /// How the sidecar authenticates to the server; absent for a server
    /// without client auth (reachable only through network policy), which
    /// the sidecar reaches with no credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<GrantAuth>,
    /// The grant's tool entries (§9.1, §9.4): its allowlist, each entry a
    /// tool name or glob with its policy (a plain name is `allow`). A tool
    /// no entry matches is denied and hidden. `None` forwards every tool,
    /// each under the §9.4 default policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<McpTool>>,
    /// File rules (§9.6): per tool, how a file argument or a file result
    /// travels as plain HTTP through one of the agent's `http` grants
    /// instead of as base64 inside the call. A Daimyo convention, not MCP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<McpFileRule>>,
    /// Explicit SEP-3415 event permissions, separate from `tools`.
    /// Omitting `events` grants zero event permissions (fail closed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events: Option<Vec<crate::tool_policy::McpEventPermission>>,
}

impl McpGrant {
    /// Returns `true` iff this grant explicitly allows consuming `event` with `args`.
    ///
    /// Denies fail closed over allows; omitting `events` permits nothing.
    pub fn allows_event(&self, event: &str, args: &serde_json::Map<String, Value>) -> bool {
        let Some(entries) = &self.events else {
            return false;
        };
        let mut allowed = false;
        for perm in entries {
            if perm.matches(event, args) {
                match perm.entry().policy {
                    crate::tool_policy::ToolPolicy::Deny
                    | crate::tool_policy::ToolPolicy::Ask
                    | crate::tool_policy::ToolPolicy::Auto => return false,
                    crate::tool_policy::ToolPolicy::Allow => allowed = true,
                }
            }
        }
        allowed
    }

    /// Validates that `tool` is explicitly authorized for unattended read-only
    /// probing on this grant.
    ///
    /// Requires an explicit matching `tools` entry with `policy: allow`, no
    /// `when` guard, and `readOnly: true`. Discovery annotations from
    /// `tools/list` are never consulted.
    pub fn is_unattended_read_tool(&self, tool: &str) -> Result<(), &'static str> {
        let Some(entries) = &self.tools else {
            return Err("mcp grant has no explicit tool allowlist or readOnly classification");
        };
        let mut matched_read_only = false;
        for item in entries {
            let entry = item.entry();
            if !crate::tool_policy::glob_matches(&entry.name, tool) {
                continue;
            }
            match entry.policy {
                crate::tool_policy::ToolPolicy::Deny => return Err("mcp tool is denied"),
                crate::tool_policy::ToolPolicy::Ask => {
                    return Err("mcp tool requires approval and cannot run unattended");
                }
                crate::tool_policy::ToolPolicy::Auto => {
                    return Err("mcp tool has dynamic policy and cannot run unattended");
                }
                crate::tool_policy::ToolPolicy::Allow => {
                    if entry.when.is_some() {
                        return Err("mcp tool has conditional guard and cannot run unattended");
                    }
                    if !entry.read_only {
                        return Err("mcp tool is not explicitly classified readOnly: true");
                    }
                    matched_read_only = true;
                }
            }
        }
        if matched_read_only {
            Ok(())
        } else {
            Err("mcp tool is not allowed by grant")
        }
    }
}

/// The access an s3 prefix grants (section 9.1). write includes read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum S3Access {
    /// Read objects and list under the prefix.
    Read,
    /// Read and write objects under the prefix.
    Write,
}

/// One prefix an s3 grant allows (section 9.1, section 11c.2).
///
/// `prefix` is a section 11c.1 prefix and may contain the placeholders
/// `<self>` and `<owner>`, which the broker resolves when it mints the grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct S3Prefix {
    /// The object-key prefix, with optional `<self>` and `<owner>` placeholders.
    pub prefix: String,
    /// Whether the prefix may be written.
    pub access: S3Access,
}

/// An s3 grant declaration (section 9.1).
///
/// The credential is the org bucket server-held key and never enters the VM;
/// the sidecar re-signs each request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct S3Grant {
    /// The prefixes the grant may reach.
    pub prefixes: Vec<S3Prefix>,
}
/// How a tunnel grant authenticates to its upstream server.
///
/// Only task tokens are accepted; a tunnel never carries a static secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum TunnelAuth {
    /// A task token with the configured `aud`, for tunnel servers that trust
    /// Daimyo's org issuer (§7.2). Sent as `Authorization: Bearer <token>`.
    TaskToken {
        /// Audience the task token is minted for.
        audience: String,
    },
}

/// A tunnel grant declaration.
///
/// Runs the client end of a workload tunnel in the sidecar, connecting to
/// upstream `url` and allowing the peer to reverse-proxy into `localhost:<port>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TunnelGrant {
    /// Upstream WebSocket URL of the tunnel server (`wss://...`).
    pub url: Url,
    /// How the sidecar authenticates to the tunnel server.
    pub auth: TunnelAuth,
    /// Optional allowlist of loopback ports the tunnel may reach.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ports: Option<Vec<u16>>,
}

/// A Secret-bound token for an operator-provisioned ServiceAccount (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KubernetesGrant {
    /// ServiceAccount name in the org's `<org>-tasks` namespace.
    pub service_account: String,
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
    /// A credential for an HTTP API, sent in a declared header or as a
    /// task token (§9.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpGrant>,
    /// An MCP server credential with an optional tool allowlist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpGrant>,
    /// A prefix-scoped credential for the org bucket (section 9.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3: Option<S3Grant>,
    /// A workload tunnel connection dialed out by the sidecar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel: Option<TunnelGrant>,
    /// A Secret-bound Kubernetes ServiceAccount credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kubernetes: Option<KubernetesGrant>,
}

impl GrantSpec {
    /// The OpenBao secrets the grant reads when it is minted: an `http` or
    /// `mcp` grant's `secret` or `oauth2ClientCredentials` auth (§9.1). A git
    /// grant's org bot token is not declared here.
    pub fn secret_refs(&self) -> impl Iterator<Item = &SecretRef> {
        let http = self.http.as_ref().and_then(|http| match &http.auth {
            Some(GrantAuth::Secret { secret, .. }) => Some(secret),
            Some(GrantAuth::OAuth2ClientCredentials { client_secret, .. }) => Some(client_secret),
            _ => None,
        });
        let mcp = self.mcp.as_ref().and_then(|mcp| match &mcp.auth {
            Some(GrantAuth::Secret { secret, .. }) => Some(secret),
            Some(GrantAuth::OAuth2ClientCredentials { client_secret, .. }) => Some(client_secret),
            _ => None,
        });
        http.into_iter().chain(mcp)
    }
}

/// What a schedule does when its previous run is still going (section 12.6).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleOverlap {
    /// Do not start a fire while the previous one is non-terminal.
    #[default]
    Skip,
    /// Start a fire anyway.
    Allow,
}

impl ScheduleOverlap {
    /// Whether this is the default skip, so it can be omitted from JSON.
    fn is_skip(overlap: &Self) -> bool {
        *overlap == Self::Skip
    }
}

/// One cron schedule on an agent or a workflow (section 12.6).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleSpec {
    /// Schedule name, unique within its owner.
    pub name: String,
    /// 5-field cron: minute hour day-of-month month day-of-week.
    pub cron: String,
    /// IANA timezone the cron is evaluated in; UTC when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// CEL over scheduledAt building the input; absent means an empty object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// Operation to run; required on an agent schedule, absent on a workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<OperationName>,
    /// Endpoint to resolve the revision from; stable when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Behaviour while the previous fire is still running; skip when absent.
    #[serde(default, skip_serializing_if = "ScheduleOverlap::is_skip")]
    pub overlap: ScheduleOverlap,
    /// Upper bound of the per-slot delay, from 0s to 1h.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter: Option<Duration>,
    /// The memory stores an agent schedule's tasks hold, beside the ones the agent's spec
    /// lists (SPEC-0004). Nobody creates such a task with a request, so the
    /// schedule names them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryMount>,
    /// Route scheduled wakes into the same keyed session used by event triggers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionTargetSpec>,
    /// Route scheduled wakes into a standing or keyed runtime swarm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<SwarmTriggerTarget>,
    /// Optional heartbeat/budget/pre-admission-check policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<crate::trigger_source::HeartbeatPolicy>,
}

impl ScheduleSpec {
    /// The timezone the cron is evaluated in, defaulting to UTC (section 12.6).
    pub fn timezone(&self) -> &str {
        self.timezone.as_deref().unwrap_or("UTC")
    }
}

/// The agent operation a standalone `Schedule` fires (§12.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScheduleTargetSpec {
    /// Agent that owns the operation.
    pub agent: AgentName,
    /// Operation to run.
    pub operation: OperationName,
    /// Endpoint to resolve the revision from; `stable` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

/// `Schedule` spec: a standalone cron that fires one agent operation (§12.6).
///
/// Distinct from the nested [`ScheduleSpec`], whose `input` is CEL. This
/// resource's `input` is a static JSON object.
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "Schedule",
    namespaced = true,
    status = "Status",
    shortname = "dschedule"
)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScheduleResourceSpec {
    /// Project the target agent belongs to.
    pub project: ProjectName,
    /// Agent operation this schedule fires.
    pub target: ScheduleTargetSpec,
    /// 5-field cron: minute hour day-of-month month day-of-week.
    pub cron: String,
    /// IANA timezone the cron is evaluated in; UTC when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Static JSON object merged into the fired task input. Explicit null
    /// means omitted, the same as an RFC 7396 removal.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_schedule_input"
    )]
    pub input: Option<serde_json::Map<String, serde_json::Value>>,
    /// Behaviour while the previous fire is still running; skip when absent.
    #[serde(default, skip_serializing_if = "ScheduleOverlap::is_skip")]
    pub overlap: ScheduleOverlap,
    /// Upper bound of the per-slot delay, from 0s to 1h.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter: Option<Duration>,
    /// The memory stores its tasks hold, beside the ones the agent's spec
    /// lists (SPEC-0004). Nobody creates such a task with a request, so the
    /// schedule names them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryMount>,
}

impl schemars::JsonSchema for ScheduleResourceSpec {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ScheduleResourceSpec")
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let mut schema = generator
            .subschema_for::<ScheduleResourceSpecFields>()
            .to_value();
        if let Some(input) = schema
            .get_mut("properties")
            .and_then(Value::as_object_mut)
            .and_then(|properties| properties.get_mut("input"))
        {
            *input = serde_json::json!({
                "description": "Static JSON object merged into the fired task input. Not CEL.",
                "type": "object",
                "nullable": true,
                "x-kubernetes-preserve-unknown-fields": true,
            });
        }
        schemars::Schema::try_from(schema).expect("schedule resource schema is an object")
    }
}

/// The derived shape of [`ScheduleResourceSpec`], without the custom `input`
/// schema. The public schema replaces `input` so nested JSON survives
/// structural pruning.
#[derive(schemars::JsonSchema)]
#[schemars(
    rename = "ScheduleResourceSpec",
    description = "`Schedule` spec: a standalone cron that fires one agent operation (§12.6). `input` is a static JSON object, not CEL."
)]
#[allow(dead_code)]
#[serde(rename_all = "camelCase")]
struct ScheduleResourceSpecFields {
    /// Project the target agent belongs to.
    project: ProjectName,
    /// Agent operation this schedule fires.
    target: ScheduleTargetSpec,
    /// 5-field cron: minute hour day-of-month month day-of-week.
    cron: String,
    /// IANA timezone the cron is evaluated in; UTC when absent.
    #[serde(default)]
    timezone: Option<String>,
    /// Static JSON object merged into the fired task input. Not CEL.
    #[serde(default)]
    input: Option<serde_json::Map<String, serde_json::Value>>,
    /// Behaviour while the previous fire is still running; skip when absent.
    #[serde(default)]
    overlap: ScheduleOverlap,
    /// Upper bound of the per-slot delay, from 0s to 1h.
    #[serde(default)]
    jitter: Option<Duration>,
    /// The memory stores its tasks hold, beside the ones the agent's spec
    /// lists (SPEC-0004).
    #[serde(default)]
    memory: Vec<crate::memory::MemoryMount>,
}

/// Accepts an object or JSON null. Null is the omitted input, matching an
/// RFC 7396 removal; arrays and scalars are rejected.
fn deserialize_schedule_input<'de, D>(
    deserializer: D,
) -> Result<Option<serde_json::Map<String, serde_json::Value>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Object(object)) => Ok(Some(object)),
        Some(other) => Err(serde::de::Error::custom(format!(
            "schedule input must be a JSON object, not {other}"
        ))),
    }
}
/// Addresses a keyed session from a trigger or workflow `agent` step (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionTargetSpec {
    /// CEL expression computing the stable session lookup key (e.g. `"incident:" + event.data.groupKey`).
    pub key: String,
    /// Policy when no session exists for `key` (`create` default, or `drop`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_missing: Option<crate::session::SessionMissingPolicy>,
    /// Policy when the latest session for `key` is `closed` (`recreate` default, `drop`, or `reject`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_closed: Option<crate::session::SessionClosedPolicy>,
    /// Optional idle TTL override when creating a new session for `key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl: Option<Duration>,
    /// Optional maximum lifetime override when creating a new session for `key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime: Option<Duration>,
}

/// Addresses a standing or keyed runtime swarm from an `Agent` trigger (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmTriggerTarget {
    /// CEL expression producing a standing swarm id (mutually exclusive with `key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// CEL expression producing a keyed swarm's `key` (mutually exclusive with `id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Recipient aliases (`["owner"]`, `[alias...]`, or `[]` for log-only).
    #[serde(default)]
    pub to: Vec<String>,
}

/// A trigger starting tasks (or waking a keyed session/swarm) from events (§6.1, SPEC-0005).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TriggerSpec {
    /// NATS subject shorthand (mutually exclusive with `source`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Typed event or observed-read source (mutually exclusive with `subject`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<crate::trigger_source::TriggerSource>,
    /// CEL filter deciding whether to start a task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// Operation to run.
    pub operation: OperationName,
    /// CEL expression building the task input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// The memory stores its tasks hold, beside the ones the agent's spec
    /// lists (SPEC-0004). Nobody creates such a task with a request, so the
    /// trigger names them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryMount>,
    /// Route matching events into a keyed session instead of a one-shot task (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionTargetSpec>,
    /// Route matching events into a standing or keyed runtime swarm (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<SwarmTriggerTarget>,
    /// Optional heartbeat, inactivity, budget, and pre-admission check policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat: Option<crate::trigger_source::HeartbeatPolicy>,
}

impl TriggerSpec {
    /// Resolves the mutually exclusive `subject` shorthand vs typed `source`.
    pub fn resolved_source(&self) -> Result<crate::trigger_source::TriggerSource, String> {
        crate::trigger_source::resolve_source(self.subject.as_deref(), self.source.as_ref())
    }

    /// Returns the NATS subject pattern when this trigger uses a NATS source.
    pub fn nats_subject(&self) -> Option<&str> {
        match (&self.subject, &self.source) {
            (Some(s), None) => Some(s.as_str()),
            (None, Some(src)) => src.nats_subject(),
            _ => None,
        }
    }
}

/// Which revision an endpoint routes to (§6.1).
///
/// Accepted forms: `latest`, a bare revision id (`r-2`, meaning pinned) and
/// `{pinned: r-2}`. Pinned revisions serialize as `{pinned: r-2}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevisionRef {
    /// The newest ready revision.
    Latest,
    /// A pinned revision.
    Pinned(RevisionId),
}

impl<'de> Deserialize<'de> for RevisionRef {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RevisionRef;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("`latest`, a revision id `r-<n>`, or `{pinned: r-<n>}`")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<RevisionRef, E> {
                if value == "latest" {
                    return Ok(RevisionRef::Latest);
                }
                RevisionId::new(value)
                    .map(RevisionRef::Pinned)
                    .map_err(|_| E::invalid_value(serde::de::Unexpected::Str(value), &self))
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<RevisionRef, A::Error> {
                let mut pinned = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key != "pinned" {
                        return Err(serde::de::Error::unknown_field(&key, &["pinned"]));
                    }
                    if pinned.is_some() {
                        return Err(serde::de::Error::duplicate_field("pinned"));
                    }
                    pinned = Some(map.next_value::<RevisionId>()?);
                }
                pinned
                    .map(RevisionRef::Pinned)
                    .ok_or_else(|| serde::de::Error::missing_field("pinned"))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

impl schemars::JsonSchema for RevisionRef {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("RevisionRef")
    }

    /// `latest` or a revision id (strings) or `{pinned: <revision>}` (an
    /// object): structural only through `x-kubernetes-preserve-unknown-fields`
    /// without a `type`, like [`PromptSource`]. A `type: string` schema made
    /// the apiserver reject every pinned endpoint, and a `oneOf` over types is
    /// not structural; the controller validates the shape when it parses the
    /// agent.
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Revision to route to: `latest`, a revision id `r-<n>` (pinned), or `{pinned: r-<n>}`.",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// One named endpoint (§6.1, §15.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct EndpointSpec {
    /// Revision to route to: `latest`, a revision id `r-<n>` (pinned), or
    /// `{pinned: r-<n>}`.
    pub revision: RevisionRef,
    /// Share of new tasks routed here (0–100), for canaries (§15.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u8>,
}

/// Sessions opt-in and bounds for an agent (§11a.1).
///
/// Agents opt in with `Agent.spec.sessions: {enabled: true, idleTtl,
/// maxLifetime}`; agents without it only ever serve one-shot tasks. The
/// defaults come from §17 (idle TTL 10 min, max lifetime 7 d), the bounds
/// (24 h, 30 d) are enforced at session creation.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionsSpec {
    /// Whether the agent serves sessions at all.
    pub enabled: bool,
    /// Idle time after which a `hot` session goes `cold`; `None` means 10 min.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl: Option<Duration>,
    /// How long a session may live; `None` means 7 d.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime: Option<Duration>,
    /// Whether session-owned background jobs are enabled (§11a.9).
    ///
    /// Default false. Enabling requires a positive finite [`Self::budget_usd`]
    /// and a runtime that implements the job contract; the compiler enforces
    /// both. This flag does not itself claim runtime support.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub background_jobs: bool,
    /// Session-wide model spend cap in USD, required when [`Self::background_jobs`]
    /// is true (§11a.9). Positive and finite. `None` leaves the existing
    /// per-turn grant unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_usd: Option<f64>,
    /// The state machine every session of this agent runs (roadmap #2):
    /// its states pick the operation, model, busy policy and capabilities of
    /// each turn, and every message, signal, alarm and turn end lands in its
    /// durable inbox. `None` keeps the plain message-per-turn session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<crate::machine::MachineDef>,
}

impl SessionsSpec {
    /// Whether the agent serves sessions: the block is present and enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// The idle TTL, defaulting to 10 minutes (§17).
    pub fn idle_ttl(&self) -> StdDuration {
        self.idle_ttl
            .map(|ttl| StdDuration::from_secs(ttl.as_secs()))
            .unwrap_or_else(|| StdDuration::from_secs(10 * 60))
    }

    /// The maximum session lifetime, defaulting to 7 days (§17).
    pub fn max_lifetime(&self) -> StdDuration {
        self.max_lifetime
            .map(|ttl| StdDuration::from_secs(ttl.as_secs()))
            .unwrap_or_else(|| StdDuration::from_secs(7 * 86_400))
    }
}

/// What the loss of a task's own instance does to the task (§8.7).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum OnLost {
    /// The task ends `lost`, as before durability (§8.5).
    #[default]
    Fail,
    /// The engine relaunches the task on a new pod with its journal (§8.7).
    Resume,
}

/// `Agent.spec.durability`: how the agent's tasks survive the loss of their
/// own VM (§8.7).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DurabilitySpec {
    /// What a lost instance does: `fail` (the default) ends the task `lost`;
    /// `resume` relaunches it from its journal.
    #[serde(default)]
    pub on_lost: OnLost,
    /// Resumes a lost task gets before it ends `lost`; 1–10, default 3.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_resumes: Option<u8>,
}

impl DurabilitySpec {
    /// The resume budget, defaulting to 3 (§8.7).
    pub fn max_resumes_or_default(self) -> u8 {
        self.max_resumes.unwrap_or(3)
    }

    /// Whether a lost instance resumes the task instead of ending it `lost`.
    pub fn resumes(self) -> bool {
        self.on_lost == OnLost::Resume
    }
}

/// The coding-agent CLI a declarative agent runs on (§6.3).
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum HarnessKind {
    /// Claude Code, `claude -p --output-format stream-json`.
    ClaudeCode,
    /// omp, `omp -p --mode json`.
    Omp,
    /// The molecule agent: a wasm component run by the molecule runner pool,
    /// one instance per task or session turn, no pod (SPEC-0003).
    Molecule,
    /// AWS Strands (`@strands-agents/harness`), running in-process on Bun with
    /// native MCP, Monty programmatic tool calling, interventions and sessions.
    Strands,
    /// Google Antigravity CLI (`agy --input-format stream-json --output-format stream-json`),
    /// self-authenticated via the operator's personal Google Antigravity CLI subscription.
    Agy,
}

impl HarnessKind {
    /// Every harness kind, in declaration order.
    pub const ALL: [HarnessKind; 5] = [
        Self::ClaudeCode,
        Self::Omp,
        Self::Molecule,
        Self::Strands,
        Self::Agy,
    ];

    /// The wire name: `claude-code`, `omp`, `molecule`, `strands` or `agy`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Omp => "omp",
            Self::Molecule => "molecule",
            Self::Strands => "strands",
            Self::Agy => "agy",
        }
    }

    /// Whether the harness routes model calls through a LiteLLM `model` grant.
    /// `agy` authenticates directly with Google Antigravity OAuth and never uses LiteLLM.
    pub fn requires_model_grant(self) -> bool {
        self != Self::Agy
    }

    /// Whether the kind runs as wasm instances in the molecule runner pool
    /// rather than in a pod.
    pub fn is_molecule(self) -> bool {
        self == Self::Molecule
    }

    /// Whether the kind's pinned runtime has a dial for `slot` (§6.3): Claude
    /// Code 2.1.123 reads `ANTHROPIC_SMALL_FAST_MODEL` /
    /// `ANTHROPIC_DEFAULT_HAIKU_MODEL` and `CLAUDE_CODE_SUBAGENT_MODEL` and
    /// compacts on the conversation model; omp 18.8.7 has `smol` and `task`
    /// model roles and a per-model `compactionModel`; strands supports `auxModel`
    /// (`small`/`compaction`) and subagent model selection.
    pub fn supports(self, slot: HarnessModelSlot) -> bool {
        matches!(
            (self, slot),
            (
                Self::ClaudeCode,
                HarnessModelSlot::Small | HarnessModelSlot::Subagent
            ) | (
                Self::Omp | Self::Strands,
                HarnessModelSlot::Small | HarnessModelSlot::Subagent | HarnessModelSlot::Compaction
            ) | (
                Self::Molecule,
                HarnessModelSlot::Decision
                    | HarnessModelSlot::Compaction
                    | HarnessModelSlot::Subagent
            )
        )
    }

    /// Whether this harness kind supports `temperature`.
    pub fn supports_temperature(self) -> bool {
        self.is_molecule()
    }

    /// Supported named reasoning effort levels for CLI harnesses (`omp`, `claude-code`).
    pub const CLI_REASONING_EFFORT_LEVELS: [&'static str; 3] = ["low", "medium", "high"];

    /// Supported named reasoning effort levels for Google Antigravity CLI (`agy`).
    pub const AGY_REASONING_EFFORT_LEVELS: [&'static str; 6] =
        ["none", "low", "medium", "high", "xhigh", "max"];

    /// Whether this harness kind supports `reasoningEffort`.
    pub fn supports_reasoning_effort(self) -> bool {
        matches!(
            self,
            Self::Molecule | Self::Omp | Self::ClaudeCode | Self::Agy
        )
    }

    /// Validates a `reasoningEffort` value for this harness kind.
    ///
    /// Molecule keeps accepting any non-empty value; `omp` and `claude-code`
    /// require one of `low`, `medium`, or `high` (§8.6); `agy` accepts
    /// `none`, `low`, `medium`, `high`, `xhigh`, or `max`. Other harness kinds
    /// do not support `reasoningEffort`.
    pub fn validate_reasoning_effort(self, effort: &str, field: &str) -> Result<(), String> {
        if !self.supports_reasoning_effort() {
            return Err(format!(
                "{field} is not supported by the {self} harness; only molecule, omp, claude-code, and agy support reasoningEffort"
            ));
        }
        if effort.trim().is_empty() {
            return Err(format!("{field} must not be empty"));
        }
        if matches!(self, Self::Omp | Self::ClaudeCode)
            && !Self::CLI_REASONING_EFFORT_LEVELS.contains(&effort)
        {
            return Err(format!(
                "{field} {effort:?} is not supported by the {self} harness; expected one of {}",
                Self::CLI_REASONING_EFFORT_LEVELS.join(", ")
            ));
        }
        if self == Self::Agy && !Self::AGY_REASONING_EFFORT_LEVELS.contains(&effort) {
            return Err(format!(
                "{field} {effort:?} is not supported by the {self} harness; expected one of {}",
                Self::AGY_REASONING_EFFORT_LEVELS.join(", ")
            ));
        }
        Ok(())
    }
}

impl fmt::Display for HarnessKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One model slot a harness can point at another alias (§6.3): the CLI's
/// own lightweight calls, its delegated sub-agents and context compaction.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum HarnessModelSlot {
    /// The CLI's small/fast model for its lightweight background calls.
    Small,
    /// The model the CLI's own sub-agents run on.
    Subagent,
    /// The model the CLI compacts context with.
    Compaction,
    /// The Molecule skill router's decision endpoint.
    Decision,
}

impl HarnessModelSlot {
    /// Every slot, in declaration order.
    pub const ALL: [HarnessModelSlot; 4] = [
        Self::Small,
        Self::Subagent,
        Self::Compaction,
        Self::Decision,
    ];

    /// The slot name on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Small => "small",
            Self::Subagent => "subagent",
            Self::Compaction => "compaction",
            Self::Decision => "decision",
        }
    }
}

impl fmt::Display for HarnessModelSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Model alias or explicit role-local fallback chain, in dispatch order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ModelRoute {
    /// No explicit fallback list.
    Alias(String),
    /// A model with its own backup aliases.
    Chain {
        /// First choice.
        model: String,
        /// Additional candidates, in priority order.
        #[serde(default)]
        fallbacks: Vec<String>,
    },
}

impl ModelRoute {
    /// Requested alias.
    pub fn model(&self) -> &str {
        match self {
            Self::Alias(alias) | Self::Chain { model: alias, .. } => alias,
        }
    }
    /// Only the role's own fallbacks.
    pub fn fallbacks(&self) -> &[String] {
        match self {
            Self::Alias(_) => &[],
            Self::Chain { fallbacks, .. } => fallbacks,
        }
    }
}

impl From<&str> for ModelRoute {
    fn from(alias: &str) -> Self {
        Self::Alias(alias.into())
    }
}

impl schemars::JsonSchema for ModelRoute {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ModelRoute".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // Kubernetes structural schemas cannot union strings and objects.
        schemars::json_schema!({"x-kubernetes-preserve-unknown-fields": true})
    }
}

/// The harness's model slots (§6.3): each alias must be allowed by the
/// agent's model grant, and the kind must support the slot — a slot the
/// CLI cannot use is refused at admission. Unset chat slots use the main
/// [`HarnessSpec::model`] alias. Decisions require a separate granted model.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelSlots {
    /// Molecule primary alias or {model, fallbacks}. Replaces harness.model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary: Option<ModelRoute>,
    /// The CLI's small/fast model (Claude Code's `ANTHROPIC_SMALL_FAST_MODEL`
    /// and `ANTHROPIC_DEFAULT_HAIKU_MODEL`, omp's `smol` role).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub small: Option<String>,
    /// The model the CLI's sub-agents run on (Claude Code's
    /// `CLAUDE_CODE_SUBAGENT_MODEL`, omp's `task` role).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<ModelRoute>,
    /// The model the CLI compacts context with (omp's per-model
    /// `compactionModel`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<ModelRoute>,
    /// Molecule skill routing alias for /v1/decisions. Defaults to gemini/gemini-decision-2 when granted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<ModelRoute>,
}

impl HarnessModelSlots {
    /// All roles accepting Molecule chains, in declaration order.
    pub fn routes(&self) -> impl Iterator<Item = (&'static str, &ModelRoute)> {
        [
            ("primary", &self.primary),
            ("subagent", &self.subagent),
            ("compaction", &self.compaction),
            ("decision", &self.decision),
        ]
        .into_iter()
        .filter_map(|(name, route)| Some((name, route.as_ref()?)))
    }

    /// The alias `slot` is pinned to.
    pub fn get(&self, slot: HarnessModelSlot) -> Option<&str> {
        match slot {
            HarnessModelSlot::Small => self.small.as_deref(),
            HarnessModelSlot::Subagent => self.subagent.as_ref().map(ModelRoute::model),
            HarnessModelSlot::Compaction => self.compaction.as_ref().map(ModelRoute::model),
            HarnessModelSlot::Decision => self.decision.as_ref().map(ModelRoute::model),
        }
    }

    /// The set slots and their aliases, in declaration order.
    pub fn filled(&self) -> impl Iterator<Item = (HarnessModelSlot, &str)> {
        HarnessModelSlot::ALL.into_iter().filter_map(|slot| {
            let alias = self.get(slot)?;
            Some((slot, alias))
        })
    }

    /// Whether every slot is unset.
    pub fn is_empty(&self) -> bool {
        self.primary.is_none()
            && self.get(HarnessModelSlot::Small).is_none()
            && self.get(HarnessModelSlot::Subagent).is_none()
            && self.get(HarnessModelSlot::Compaction).is_none()
            && self.get(HarnessModelSlot::Decision).is_none()
    }
}

/// A key of a ConfigMap in the agent's `org-<org>` namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigMapKey {
    /// ConfigMap name.
    pub config_map: String,
    /// Key inside the ConfigMap.
    pub key: String,
}

/// Where a harness system prompt comes from: inline text or a ConfigMap key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PromptSource {
    /// The prompt text itself.
    Inline(String),
    /// `{configMap, key}` in the agent's namespace.
    ConfigMap(ConfigMapKey),
}

impl schemars::JsonSchema for PromptSource {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("PromptSource")
    }

    /// A string or an object: structural only through
    /// `x-kubernetes-preserve-unknown-fields` without a `type`; the
    /// controller validates the shape when it compiles the revision.
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "The system prompt: inline text, or `{configMap, key}` naming a ConfigMap key in the agent's namespace.",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// Harness built-in tool groups (§6.3, §9.4): off, on and allowed (`true`),
/// or on with a policy (`{policy, when?}`). Every group is off unless set.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct HarnessTools {
    /// Shell commands.
    #[serde(default)]
    pub bash: HarnessTool,
    /// Reading, searching and editing files.
    #[serde(default)]
    pub files: HarnessTool,
    /// Web fetch and web search.
    #[serde(default)]
    pub web: HarnessTool,
    /// Set false to disable the built-in ask_user tool.
    #[serde(default, rename = "askUser", skip_serializing_if = "Option::is_none")]
    pub ask_user: Option<bool>,
}

impl HarnessTools {
    /// The group's setting: `bash`, `files` or `web`.
    pub fn group(&self, group: &str) -> Option<&HarnessTool> {
        match group {
            "bash" => Some(&self.bash),
            "files" => Some(&self.files),
            "web" => Some(&self.web),
            _ => None,
        }
    }

    /// One [`ToolPolicyEntry`] per enabled group (§9.4): the entries the
    /// broker writes into the task's grants file and the harness runner
    /// turns into CLI flags.
    pub fn policy_entries(&self) -> Vec<ToolPolicyEntry> {
        crate::tool_policy::BUILTIN_GROUPS
            .iter()
            .filter_map(|group| {
                let tool = self.group(group)?;
                tool.enabled().then(|| match tool.policy() {
                    Some(policy) => policy.entry(group),
                    None => ToolPolicyEntry {
                        name: (*group).to_owned(),
                        policy: crate::tool_policy::ToolPolicy::Allow,
                        when: None,
                        read_only: false,
                    },
                })
            })
            .collect()
    }
}

/// How [`HarnessSpec::system_prompt`] combines with the harness CLI's built-in
/// system prompt (§6.3).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum SystemPromptMode {
    /// Append `systemPrompt` after the harness CLI's built-in prompt (default).
    #[default]
    Append,
    /// Replace the harness CLI's built-in coding persona with `systemPrompt`
    /// plus a minimal runtime frame (supported by the `omp` harness).
    Replace,
}

impl SystemPromptMode {
    /// True for the default [`SystemPromptMode::Append`] variant, used to omit
    /// the field when serializing default specs.
    #[must_use]
    pub fn is_append(&self) -> bool {
        matches!(self, Self::Append)
    }
}

/// A declarative agent running a coding-agent CLI on a harness image (§6.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSpec {
    /// The CLI to run.
    pub kind: HarnessKind,
    /// Image to run instead of the built-in image for `kind` (§6.3), pinned
    /// to a digest (`name@sha256:<hex>`). It must be built FROM that image;
    /// skills it ships under `/opt/daimyo/skills/<name>/SKILL.md` are
    /// installed like bundle skills. A custom image needs a passing
    /// attestation for its digest, like an image agent's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Primary alias, required unless models.primary is set.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    /// System prompt appended to (or, with `systemPromptMode: replace`,
    /// replacing) the harness's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<PromptSource>,
    /// How `systemPrompt` combines with the harness's built-in prompt
    /// (`append` or `replace`); defaults to `append`.
    #[serde(default, skip_serializing_if = "SystemPromptMode::is_append")]
    pub system_prompt_mode: SystemPromptMode,
    /// IANA timezone (e.g. `America/Toronto`) exposed as `TZ` to the harness
    /// process; defaults to the container timezone (UTC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Skills: directories under `skills/` in the pinned ConfigBundle version.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skills: Vec<String>,
    /// omp task-agent definitions: each name is the file `agents/<name>.md`
    /// in the pinned ConfigBundle version, installed into omp's user agent
    /// directory so it overrides a bundled agent of the same name (§6.3).
    /// Only the `omp` kind consumes them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<String>,
    /// Built-in tool groups to enable.
    #[serde(default)]
    pub tools: HarnessTools,
    /// Maximum agent turns per task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<u32>,
    /// Maximum turns per child agent; unset uses the Molecule default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub child_max_turns: Option<u32>,
    /// Maximum structured-answer repair attempts; unset uses the Molecule default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub answer_repair_attempts: Option<u32>,
    /// Identical failures before stopping; unset uses the Molecule default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub max_identical_failures: Option<u32>,
    /// Optional sampling temperature forwarded to the model provider (`0.0..=2.0`).
    /// Currently supported by the `molecule` harness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// Optional reasoning effort passed to the model provider (for example
    /// `low`, `medium`, `high`, `max`). Currently supported by the `molecule`
    /// harness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Whether to expose the built-in `update_plan` tool; defaults to `true`
    /// when omitted. Set to `false` to omit `update_plan` on Molecule agents
    /// (only frees an Anthropic tool cache breakpoint if no other eligible tool
    /// such as `task` remains). Currently supported by the `molecule` harness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<bool>,
    /// Model slots the CLI's own secondary calls run on (§6.3): each alias
    /// must be in a model grant, and the kind must support the slot.
    #[serde(default, skip_serializing_if = "HarnessModelSlots::is_empty")]
    pub models: HarnessModelSlots,
    /// Ordered fallback model aliases tried automatically by the sidecar model
    /// proxy when the primary model returns a retryable error (429/5xx/quota;
    /// never on task budget exhaustion). Every alias must be in a model grant.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallback_models: Vec<String>,
}

impl HarnessSpec {
    /// Effective default before task and operation overrides.
    pub fn primary_model(&self) -> &str {
        self.models
            .primary
            .as_ref()
            .map(ModelRoute::model)
            .unwrap_or(&self.model)
    }
    /// Primary backups, including the legacy harness-level list.
    pub fn primary_fallbacks(&self) -> &[String] {
        match &self.models.primary {
            Some(route @ ModelRoute::Chain { .. }) => route.fallbacks(),
            _ => &self.fallback_models,
        }
    }

    /// The operation a harness agent serves when it declares none (§6.3).
    pub const DEFAULT_OPERATION: &'static str = "ask";

    /// The `ask` input schema: `{prompt, files?}`.
    ///
    /// `files` are workspace paths (strings or `{path}` objects) the prompt
    /// refers to.
    pub fn ask_input_schema() -> Value {
        serde_json::json!({
            "type": "object",
            "required": ["prompt"],
            "properties": {
                "prompt": { "type": "string", "minLength": 1 },
                "files": {
                    "type": "array",
                    "items": {
                        "anyOf": [
                            { "type": "string" },
                            {
                                "type": "object",
                                "required": ["path"],
                                "properties": { "path": { "type": "string" } }
                            }
                        ]
                    }
                }
            }
        })
    }

    /// The default output schema: `{text, artifacts?}`.
    pub fn text_output_schema() -> Value {
        serde_json::json!({
            "type": "object",
            "required": ["text"],
            "properties": {
                "text": { "type": "string" },
                "artifacts": { "type": "array" }
            }
        })
    }
}

impl AgentSpec {
    /// The operations the agent serves, with the harness defaults applied (§6.3).
    ///
    /// Image agents' operations are returned as declared. A harness agent
    /// that declares none serves `ask`; a harness operation without an
    /// `inputSchema` takes the `ask` input (or any object when it has a
    /// `promptTemplate`), and one without an `outputSchema` returns `{text}`.
    pub fn served_operations(&self) -> Vec<OperationSpec> {
        if self.harness.is_none() {
            return self.operations.clone();
        }
        if self.operations.is_empty() {
            return vec![OperationSpec {
                name: OperationName::new(HarnessSpec::DEFAULT_OPERATION)
                    .expect("`ask` is a valid operation name"),
                input_schema: Some(SchemaRef::Inline(HarnessSpec::ask_input_schema().into())),
                output_schema: Some(SchemaRef::Inline(HarnessSpec::text_output_schema().into())),
                deadline: None,
                prompt_template: None,
                harness: None,
            }];
        }
        self.operations
            .iter()
            .map(|operation| {
                let mut served = operation.clone();
                served.input_schema.get_or_insert_with(|| {
                    let schema = if operation.prompt_template.is_some() {
                        serde_json::json!({ "type": "object" })
                    } else {
                        HarnessSpec::ask_input_schema()
                    };
                    SchemaRef::Inline(schema.into())
                });
                served.output_schema.get_or_insert_with(|| {
                    SchemaRef::Inline(HarnessSpec::text_output_schema().into())
                });
                served
            })
            .collect()
    }
}

/// A mandatory, controller-verified execution guarantee.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PlacementGuarantee {
    /// Every reachable upstream requires client authentication.
    MediatedEgress,
}

/// One sandbox destination. Service addresses use name.namespace.svc.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SandboxEgress {
    /// Exact FQDN, cluster service DNS name, IP address or CIDR.
    pub destination: String,
    /// Destination port, 1 through 65535.
    #[schemars(range(min = 1, max = 65535))]
    pub port: u16,
    /// Transport, default TCP.
    #[serde(default)]
    pub protocol: EgressProtocol,
}

/// Sandbox egress transport.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "UPPERCASE")]
pub enum EgressProtocol {
    /// TCP.
    #[default]
    Tcp,
    /// UDP.
    Udp,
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
    /// Mandatory placement guarantees. Missing guarantees prevent execution.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requirements: Vec<PlacementGuarantee>,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Trust boundary of the model running this agent.
    #[serde(default)]
    pub trust: AgentTrust,
    /// What the agent does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Contract version, e.g. `v1`; defaults to `v1`.
    #[serde(default = "default_contract")]
    pub contract: String,
    /// Container image, by digest once ready (§6.2). Exactly one of `image`
    /// and `harness` is set (condition `HarnessAndImage`, §6.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// A declarative agent compiled onto a harness image (§6.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<HarnessSpec>,
    /// Container resources; defaults to 1 CPU, 2Gi memory, 2Gi workspace.
    /// `cpu` and `memory` are the limits; `requests` may reserve less, each
    /// request defaulting to its limit.
    #[serde(default)]
    pub resources: Resources,
    /// Operations the agent serves; a harness agent without any serves `ask`.
    #[serde(default)]
    pub operations: Vec<OperationSpec>,
    /// Config bundle to run; absent means an empty bundle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<ConfigRef>,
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
    /// Cron schedules (section 12.6).
    #[serde(default)]
    pub schedules: Vec<ScheduleSpec>,
    /// Named endpoints.
    #[serde(default)]
    pub endpoints: BTreeMap<String, EndpointSpec>,
    /// Session support (§11a.1); absent means one-shot tasks only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions: Option<SessionsSpec>,
    /// Durability of the agent's tasks (§8.7); absent means `onLost: fail`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<DurabilitySpec>,
    /// Memory stores attached to the agent's tasks and sessions (§11c.3).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryMount>,
    /// PersistentVolumeClaims of the org's task namespace mounted into the
    /// agent's tasks and sessions at `/mnt/<name>` (§11c.4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::mounts::AgentMount>,
    /// Commit attribution for this agent's pods, over the org's `git.author`
    /// and the per-agent GitLab user. Push authentication is unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<AgentGit>,
}

/// An agent's Git settings (`Agent.spec.git`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentGit {
    /// The author and committer of every commit the agent makes, set as
    /// `GIT_AUTHOR_*` and `GIT_COMMITTER_*` on its pods; absent, the org's
    /// `git.author` applies, then the per-agent user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<GitAuthor>,
}

/// The contract version an `Agent` without `contract` runs (§13).
fn default_contract() -> String {
    "v1".to_owned()
}

/// Reference to a config bundle version's JSON contents stored in the org's
/// S3-compatible bucket (`Org.spec.storage.bucket`).
///
/// Keeping large payloads in object storage lets `ConfigBundle` remain the
/// authoritative, append-only Kubernetes resource without running into etcd's
/// 1.5 MiB object size limit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BundleStorageRef {
    /// Object key in the org bucket (under `bundles/<bundle>/`).
    pub key: String,
    /// Canonical lowercase hex SHA-256 of the bundle's JSON contents.
    pub sha256: String,
    /// Sorted `<name>` skill directories containing `skills/<name>/SKILL.md`,
    /// cached on the CR so summary reads do not need an object-store fetch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skills: Vec<String>,
}

/// One version of a config bundle (P2).
///
/// Exactly one of `contents` (inline JSON object) and `storage` (content-addressed
/// object reference in the org's storage bucket) is set. The generated CRD
/// enforces this with an `x-kubernetes-validations` CEL rule.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BundleVersion {
    /// Version number, starting at 1.
    pub version: u32,
    /// Inline bundle contents. Exactly one of `contents` and `storage` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contents: Option<FreeformJson>,
    /// External bundle contents stored in the org bucket. Exactly one of
    /// `contents` and `storage` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<BundleStorageRef>,
}

impl BundleVersion {
    /// Constructs a bundle version whose JSON contents live inline on the CR.
    pub fn inline(version: u32, contents: impl Into<FreeformJson>) -> Self {
        Self {
            version,
            contents: Some(contents.into()),
            storage: None,
        }
    }

    /// Constructs a bundle version whose JSON contents live in the org bucket.
    pub fn stored(version: u32, storage: BundleStorageRef) -> Self {
        Self {
            version,
            contents: None,
            storage: Some(storage),
        }
    }
}

impl schemars::JsonSchema for BundleVersion {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("BundleVersion")
    }

    /// The derived schema plus the exactly-one-of rule the apiserver enforces
    /// as a CEL validation (`x-kubernetes-validations`): setting both
    /// `contents` and `storage`, or neither, is rejected at apply time.
    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let mut schema = generator.subschema_for::<BundleVersionSchema>();
        if let Some(object) = schema.as_object_mut() {
            object.insert(
                "x-kubernetes-validations".to_owned(),
                serde_json::json!([{
                    "rule": "(has(self.contents) ? 1 : 0) + (has(self.storage) ? 1 : 0) == 1",
                    "message": "exactly one of contents and storage must be set",
                }]),
            );
        }
        schema
    }
}

/// The derived-schema shape of `BundleVersion`, kept separate so the manual
/// `JsonSchema` impl above can add the exactly-one-of validation without
/// recursing into itself.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(description = "One version of a config bundle (P2).")]
struct BundleVersionSchema {
    /// Version number, starting at 1.
    version: u32,
    /// Inline bundle contents. Exactly one of `contents` and `storage` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    contents: Option<FreeformJson>,
    /// External bundle contents stored in the org bucket. Exactly one of
    /// `contents` and `storage` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage: Option<BundleStorageRef>,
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

/// The longest TTL any sandbox may have, whatever its class says (§17).
pub const SANDBOX_TTL_MAX_SECS: u64 = 24 * 3600;

/// The largest `/workspace` volume a pod may request, in bytes (§17: 20 GiB).
pub const WORKSPACE_MAX_BYTES: u64 = 20 * 1024 * 1024 * 1024;

/// `SandboxClass` spec (S1): the image, resources and TTLs of one sandbox class.
///
/// Exactly one of `image` and `imageRepository` is set: `image` is a fixed
/// image pinned to a digest, while `imageRepository` names the repository
/// whose digest each sandbox create supplies (`<repository>@sha256:<64 hex>`),
/// or, ending in `/`, a path prefix admitting every repository under it
/// (`registry.example/team/` admits `registry.example/team/app/ci`). The
/// `x-kubernetes-validations` rule on the generated CRD rejects a spec
/// setting both or neither.
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize)]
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
    /// Explicit outbound destinations. No agent or org allowlist is inherited.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub egress: Vec<SandboxEgress>,
    /// Container image, pinned to a digest (`name@sha256:<hex>`). Exactly one
    /// of `image` and `imageRepository` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Image repository (no tag or digest) whose digest each sandbox create
    /// supplies, or a path prefix ending in `/` admitting every repository
    /// under it. Exactly one of `image` and `imageRepository` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_repository: Option<String>,
    /// CPU, memory and `/workspace` size for the sandbox pod.
    pub resources: Resources,
    /// TTL applied when a caller omits one.
    pub default_ttl: Duration,
    /// The longest TTL a caller may request.
    pub max_ttl: Duration,
    /// Optional non-secret static environment variables injected into every
    /// sandbox container created from this class (for example `HTTP_PROXY`,
    /// `HTTPS_PROXY`, `NO_PROXY`, or `SSL_CERT_FILE` for generic images).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Opt in to the server's static Nix runtime (`[nix]` with an `image`):
    /// a writable `/nix` store outside `/workspace`, `/etc/nix/nix.conf` and
    /// `nix` on `PATH`. Ignored when the server has no Nix image configured.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nix: bool,
    /// The pod's `runtimeClassName` (for example `kata-swarm`); the server's
    /// `[sandbox] runtimeClass` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_class_name: Option<String>,
    /// Swarm-shared mode: the class backs a swarm sandbox (one pod per
    /// swarm, one container per member of its roles) instead of standalone
    /// sandboxes. See [`SwarmSharedSpec`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<SwarmSharedSpec>,
}

/// A [`SandboxClassSpec`]'s swarm-shared mode.
///
/// The class's `resources.cpu`/`memory` (and `requests`) become pod-level
/// resources (`spec.resources`), and no container states any, so each
/// container may use the whole pod (one VM under Kata) while the scheduler
/// and the runtime see one budget. `resources.workspace` sizes each
/// container's own work volume. Every container runs the class image with a
/// reaping init as PID 1 under the restricted security profile.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmSharedSpec {
    /// Volumes every container mounts read-write, for caches members may
    /// share (a package cache, a compiler cache). Their contents survive a
    /// member's release; nothing else of a member's does.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caches: Vec<SharedCache>,
    /// How long the pod stays up with no member bound to it (default 15m).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl: Option<Duration>,
    /// What the image offers, in a line, as the agents' shell tool
    /// describes it (for example `Debian trixie, rust 1.99, node 22`).
    /// Declared by whoever builds the image; nothing is inferred.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Commands the image is known to provide (`cargo`, `rg`, `jq`), shown
    /// with the description.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<String>,
}

/// One shared cache volume of a swarm-shared class.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SharedCache {
    /// Volume name: a DNS label, unique within the class.
    pub name: String,
    /// Absolute mount path in every container, outside `/workspace`.
    pub path: String,
    /// `emptyDir` size limit, for example `20Gi`.
    pub size: String,
}

impl SwarmSharedSpec {
    /// The idle TTL, defaulting to 15 minutes.
    pub fn idle_ttl(&self) -> StdDuration {
        self.idle_ttl
            .map_or(StdDuration::from_secs(15 * 60), |ttl| ttl.to_std())
    }

    /// What is wrong with the caches: names must be distinct DNS labels,
    /// paths absolute, normalized and clear of reserved mounts, sizes quantities.
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut names = std::collections::BTreeSet::new();
        for cache in &self.caches {
            let label = !cache.name.is_empty()
                && cache.name.len() <= 40
                && cache.name.starts_with(|c: char| c.is_ascii_lowercase())
                && !cache.name.ends_with('-')
                && cache
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
            if !label {
                out.push(format!(
                    "swarm.caches name {:?} must be a DNS label of at most 40 characters",
                    cache.name
                ));
            }
            if !names.insert(cache.name.as_str()) {
                out.push(format!("swarm.caches name {:?} is repeated", cache.name));
            }
            let path = &cache.path;
            let normalized = path.starts_with('/')
                && path.len() > 1
                && !path.ends_with('/')
                && path[1..]
                    .split('/')
                    .all(|part| !part.is_empty() && part != "." && part != "..");
            if !normalized {
                out.push(format!(
                    "swarm.caches path {path:?} must be an absolute, normalized path"
                ));
            } else if let Some(root) = ["/workspace", "/tmp", "/var/tmp", "/nix", "/opt/daimyo"]
                .into_iter()
                .find(|root| {
                    let path = std::path::Path::new(path);
                    path.starts_with(root) || std::path::Path::new(root).starts_with(path)
                })
            {
                out.push(format!("swarm.caches path {path:?} overlaps {root}"));
            }
            if crate::quantity::value(&cache.size).is_none() {
                out.push(format!(
                    "swarm.caches size {:?} is not a Kubernetes quantity",
                    cache.size
                ));
            }
        }
        out
    }
}

impl schemars::JsonSchema for SandboxClassSpec {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("SandboxClassSpec")
    }

    /// The derived schema plus the exactly-one-of rule the apiserver enforces
    /// as a CEL validation (`x-kubernetes-validations`): setting both `image`
    /// and `imageRepository`, or neither, is rejected at apply time.
    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let mut schema = generator.subschema_for::<SandboxClassSpecSchema>();
        if let Some(object) = schema.as_object_mut() {
            object.insert(
                "x-kubernetes-validations".to_owned(),
                serde_json::json!([{
                    "rule": "(has(self.image) ? 1 : 0) + (has(self.imageRepository) ? 1 : 0) == 1",
                    "message": "exactly one of image and imageRepository must be set",
                }]),
            );
        }
        schema
    }
}

/// The derived-schema shape of `SandboxClassSpec`, kept separate so the
/// manual `JsonSchema` impl above can add the exactly-one-of validation
/// without recursing into itself.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(
    description = "`SandboxClass` spec (S1): the image, resources and TTLs of one sandbox class."
)]
struct SandboxClassSpecSchema {
    /// Explicit outbound destinations. No agent or org allowlist is inherited.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 128))]
    egress: Vec<SandboxEgress>,
    /// Container image, pinned to a digest (`name@sha256:<hex>`). Exactly one
    /// of `image` and `imageRepository` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image: Option<String>,
    /// Image repository (no tag or digest) whose digest each sandbox create
    /// supplies, or a path prefix ending in `/` admitting every repository
    /// under it. Exactly one of `image` and `imageRepository` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image_repository: Option<String>,
    /// CPU, memory and `/workspace` size for the sandbox pod.
    resources: Resources,
    /// TTL applied when a caller omits one.
    default_ttl: Duration,
    /// The longest TTL a caller may request.
    max_ttl: Duration,
    /// Optional non-secret static environment variables injected into every
    /// sandbox container created from this class.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
    /// Opt in to the server's static Nix runtime (`[nix]` with an `image`):
    /// a writable `/nix` store outside `/workspace`, `/etc/nix/nix.conf` and
    /// `nix` on `PATH`. Ignored when the server has no Nix image configured.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    nix: bool,
    /// The pod's `runtimeClassName` (for example `kata-swarm`); the server's
    /// `[sandbox] runtimeClass` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime_class_name: Option<String>,
    /// Swarm-shared mode: the class backs a swarm sandbox (one pod per
    /// swarm, one container per member of its roles); `resources` become
    /// pod-level and containers state none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    swarm: Option<SwarmSharedSpec>,
}

impl SandboxClassSpec {
    /// Whether the fixed `image` is pinned to a sha256 digest. Only meaningful
    pub fn image_is_digest(&self) -> bool {
        self.image.as_deref().is_some_and(is_digest_image)
    }

    /// Whether the class is ready: its fixed `image` is digest-pinned, or its
    /// `imageRepository` is a repository reference or a repository prefix.
    /// Exactly one of the two must be set; both or neither is not ready.
    pub fn image_source_is_ready(&self) -> bool {
        match (&self.image, &self.image_repository) {
            (Some(image), None) => is_digest_image(image),
            (None, Some(repository)) => is_class_image_repository(repository),
            _ => false,
        }
    }
}

/// Whether `image` is `<repository>@sha256:<non-empty hex>`.
pub fn is_digest_image(image: &str) -> bool {
    let Some((repository, digest)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    !repository.is_empty() && !digest.is_empty() && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Whether `reference` is `<repository>@sha256:<exactly 64 hex>`, the only
/// image a sandbox create may name. The repository part carries no tag.
pub fn is_strict_digest_image(reference: &str) -> bool {
    let Some((repository, digest)) = reference.rsplit_once("@sha256:") else {
        return false;
    };
    is_repository_reference(repository)
        && digest.len() == 64
        && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The repository part of a `<repository>@sha256:<digest>` reference.
pub fn image_repository_of(reference: &str) -> Option<&str> {
    reference
        .rsplit_once("@sha256:")
        .map(|(repository, _)| repository)
}

/// Whether `repository` is a repository reference: non-empty, no tag, digest,
/// whitespace or empty path segment. A port (`host:5000/path`) is part of the
/// repository.
pub fn is_repository_reference(repository: &str) -> bool {
    !repository.is_empty()
        && repository == repository.trim()
        && !repository.contains('@')
        && !repository.contains(char::is_whitespace)
        && repository.split('/').all(|segment| !segment.is_empty())
        && repository
            .rsplit('/')
            .next()
            .is_some_and(|last| !last.contains(':'))
}

/// Whether `value` may be a class's `imageRepository`: a repository
/// reference, or a repository reference followed by `/` (a prefix).
pub fn is_class_image_repository(value: &str) -> bool {
    is_repository_reference(value.strip_suffix('/').unwrap_or(value))
}

/// Whether a class whose `imageRepository` is `allowed` admits an image from
/// `repository`. An `allowed` ending in `/` is a path prefix: it admits every
/// repository strictly under it, so `registry.example/team/` admits
/// `registry.example/team/app/ci` but neither `registry.example/team-x/ci`
/// nor itself. Any other `allowed` admits only the identical repository.
pub fn repository_allows(allowed: &str, repository: &str) -> bool {
    if allowed.ends_with('/') {
        repository.len() > allowed.len() && repository.starts_with(allowed)
    } else {
        repository == allowed
    }
}

/// Returns the `org-<org>` namespace an org's configuration lives in (§6.1).
pub fn config_namespace(org: &OrgName) -> String {
    format!("org-{org}")
}

/// Returns the `<org>-tasks` namespace task pods are created in (§6.1).
pub fn tasks_namespace(org: &OrgName) -> String {
    format!("{org}-tasks")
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

/// Free-form JSON inside a CRD spec: an inline JSON Schema, a bundle, a form.
///
/// `serde_json::Value` generates an empty schema, which the apiserver rejects
/// (`must not be empty for specified object fields`). This wrapper serializes
/// exactly like `Value` but emits `type: object` with
/// `x-kubernetes-preserve-unknown-fields: true`, so arbitrary JSON validates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FreeformJson(pub Value);

impl std::ops::Deref for FreeformJson {
    type Target = Value;
    /// Treats the wrapper as the JSON it holds.
    fn deref(&self) -> &Value {
        &self.0
    }
}

impl From<FreeformJson> for Value {
    /// Unwraps the JSON the wrapper holds.
    fn from(wrapped: FreeformJson) -> Value {
        wrapped.0
    }
}

impl From<Value> for FreeformJson {
    /// Wraps arbitrary JSON (tests, builders).
    fn from(value: Value) -> Self {
        Self(value)
    }
}

impl schemars::JsonSchema for FreeformJson {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("FreeformJson")
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "x-kubernetes-preserve-unknown-fields": true,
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
    fn secret_paths_must_stay_under_the_org_prefix() {
        let secret = |path: &str| SecretRef {
            path: path.to_owned(),
            key: "token".to_owned(),
        };
        for prefix in ["orgs/qa", "orgs/qa/", "/orgs/qa"] {
            assert_eq!(secret("orgs/qa/gitlab").check_in_org(prefix), Ok(()));
            assert_eq!(secret("orgs/qa/team/api").check_in_org(prefix), Ok(()));
        }
        for refused in [
            "orgs/personal/gitlab",
            "orgs/qa",
            "orgs/qax/gitlab",
            "/orgs/qa/gitlab",
            "orgs/qa/../personal/gitlab",
            "orgs/qa/./gitlab",
            "orgs/qa//gitlab",
            "orgs/qa/gitlab/",
            "orgs/qa/%2e%2e/personal/gitlab",
            "orgs/qa/a\\..\\b",
            "orgs/qa/gitlab?x=1",
            "orgs/qa/gitlab#x",
            "",
        ] {
            assert!(
                secret(refused).check_in_org("orgs/qa").is_err(),
                "{refused:?} must be refused"
            );
        }
        assert!(secret("orgs/qa/gitlab").check_in_org("").is_err());
        assert!(secret("orgs/qa/gitlab").check_in_org("/").is_err());
    }

    #[test]
    fn resources_requests_default_to_the_limits_and_round_trip() {
        let mut resources: Resources = serde_json::from_value(json!({
            "cpu": "1",
            "memory": "2Gi",
            "workspace": "4Gi",
        }))
        .unwrap();
        assert_eq!(resources.requests, None);
        assert_eq!(resources.cpu_request(), "1");
        assert_eq!(resources.memory_request(), "2Gi");
        assert_eq!(resources.validate(), Ok(()));
        assert_eq!(
            serde_json::to_value(&resources).unwrap().get("requests"),
            None,
            "an absent requests block serializes to no key"
        );

        resources.requests = Some(ResourceRequests {
            cpu: Some("250m".to_owned()),
            memory: None,
        });
        assert_eq!(resources.cpu_request(), "250m");
        assert_eq!(
            resources.memory_request(),
            "2Gi",
            "an absent request takes its limit"
        );
        let rendered = serde_json::to_value(&resources).unwrap();
        assert_eq!(rendered["requests"], json!({"cpu": "250m"}));
        let reparsed: Resources = serde_json::from_value(rendered).unwrap();
        assert_eq!(reparsed, resources, "requests round-trip");
    }

    #[test]
    fn a_request_above_its_limit_or_a_malformed_quantity_is_refused() {
        let resources =
            |cpu: &str, memory: &str, request_cpu: &str, request_memory: &str| Resources {
                cpu: cpu.to_owned(),
                memory: memory.to_owned(),
                workspace: "4Gi".to_owned(),
                requests: Some(ResourceRequests {
                    cpu: Some(request_cpu.to_owned()),
                    memory: Some(request_memory.to_owned()),
                }),
            };
        assert_eq!(resources("1", "2Gi", "100m", "768Mi").validate(), Ok(()));
        assert_eq!(
            resources("1", "2Gi", "1", "2Gi").validate(),
            Ok(()),
            "a request may equal its limit"
        );
        for (cpu, memory, request_cpu, request_memory) in [
            ("1", "2Gi", "2", "2Gi"),
            ("1", "2Gi", "1", "3Gi"),
            ("500m", "1Gi", "600m", "1Gi"),
            ("2", "1Gi", "3", "1Gi"),
        ] {
            let error = resources(cpu, memory, request_cpu, request_memory)
                .validate()
                .unwrap_err();
            assert!(error.contains("exceeds resources."), "{error}");
        }
        for (request_cpu, request_memory) in [("lots", "1Gi"), ("1", "2GB"), ("-1", "1Gi")] {
            let error = resources("1", "2Gi", request_cpu, request_memory)
                .validate()
                .unwrap_err();
            assert!(
                error.contains("is not a Kubernetes resource quantity"),
                "{error}"
            );
        }
        let bad_limit = Resources {
            cpu: "one".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: Some(ResourceRequests {
                cpu: Some("1".to_owned()),
                memory: None,
            }),
        };
        assert!(
            bad_limit
                .validate()
                .unwrap_err()
                .contains("resources.cpu \"one\""),
            "a request cannot be checked against a malformed limit"
        );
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
            spec.operations[0]
                .input_schema
                .as_ref()
                .unwrap()
                .config_map(),
            Some(("marrow-schemas", "shape.input.json"))
        );
        assert_eq!(spec.config.as_ref().unwrap().version, 7);
        assert_eq!(spec.grants[0].model.as_ref().unwrap().budget_usd, Some(5.0));
        assert_eq!(
            spec.grants[1].git.as_ref().unwrap().access,
            GitAccess::Write
        );
        assert_eq!(spec.endpoints["stable"].revision, RevisionRef::Latest);
        assert!(spec.sessions.is_none(), "sessions default to absent");
        // camelCase round-trip is stable.
        let rendered = serde_json::to_value(&spec).unwrap();
        assert_eq!(rendered["resources"]["workspace"], "4Gi");
        assert!(
            rendered.get("sessions").is_none(),
            "an absent sessions block serializes to no key"
        );
        assert_eq!(
            rendered["operations"][0]["inputSchema"]["$ref"],
            "configmap://marrow-schemas/shape.input.json"
        );
    }

    /// The shape users write in an Agent: `tunnel: {url, auth: {taskToken:
    /// {audience}}, ports}`.
    #[test]
    fn a_tunnel_grant_reads_and_writes_the_documented_shape() {
        let grant = GrantSpec {
            name: "browser-tunnel".to_owned(),
            model: None,
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: Some(TunnelGrant {
                url: Url::parse("wss://desktop.home.shdr.ch/api/tunnel").unwrap(),
                auth: TunnelAuth::TaskToken {
                    audience: "deskplane".to_owned(),
                },
                ports: Some(vec![5173, 3000]),
            }),
            kubernetes: None,
        };
        let documented = json!({
            "name": "browser-tunnel",
            "tunnel": {
                "url": "wss://desktop.home.shdr.ch/api/tunnel",
                "auth": {"taskToken": {"audience": "deskplane"}},
                "ports": [5173, 3000]
            }
        });
        assert_eq!(serde_json::to_value(&grant).unwrap(), documented);
        assert_eq!(
            serde_json::from_value::<GrantSpec>(documented).unwrap(),
            grant
        );
    }

    /// The shapes users write for an http grant: a static secret in a
    /// declared header, a task token with an `aud`, and no `auth` at all.
    #[test]
    fn an_http_grant_reads_and_writes_the_documented_shape() {
        let secret = GrantSpec {
            name: "gitlab-issues".to_owned(),
            model: None,
            git: None,
            http: Some(HttpGrant {
                base_url: Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
                path_prefixes: vec!["/projects/seven30%2Fbrink/issues".to_owned()],
                auth: Some(GrantAuth::Secret {
                    secret: SecretRef {
                        path: "orgs/seven30/gitlab".to_owned(),
                        key: "token".to_owned(),
                    },
                    header: HeaderRef {
                        name: "PRIVATE-TOKEN".to_owned(),
                    },
                    prefix: Some("Bearer".to_owned()),
                }),
                internal: false,
            }),
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        };
        let documented = json!({
            "name": "gitlab-issues",
            "http": {
                "baseUrl": "https://gitlab.home.shdr.ch/api/v4",
                "pathPrefixes": ["/projects/seven30%2Fbrink/issues"],
                "auth": {"secret": {
                    "secret": {"path": "orgs/seven30/gitlab", "key": "token"},
                    "header": {"name": "PRIVATE-TOKEN"},
                    "prefix": "Bearer"
                }}
            }
        });
        assert_eq!(serde_json::to_value(&secret).unwrap(), documented);
        assert_eq!(
            serde_json::from_value::<GrantSpec>(documented).unwrap(),
            secret
        );

        let task_token = GrantSpec {
            name: "deskplane".to_owned(),
            model: None,
            git: None,
            http: Some(HttpGrant {
                base_url: Url::parse("https://deskplane.home.shdr.ch").unwrap(),
                path_prefixes: vec!["/api/sessions".to_owned()],
                auth: Some(GrantAuth::TaskToken {
                    audience: "deskplane".to_owned(),
                }),
                internal: false,
            }),
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        };
        let documented = json!({
            "name": "deskplane",
            "http": {
                "baseUrl": "https://deskplane.home.shdr.ch/",
                "pathPrefixes": ["/api/sessions"],
                "auth": {"taskToken": {"audience": "deskplane"}}
            }
        });
        assert_eq!(serde_json::to_value(&task_token).unwrap(), documented);
        assert_eq!(
            serde_json::from_value::<GrantSpec>(documented).unwrap(),
            task_token
        );

        let unauthenticated = GrantSpec {
            name: "pagerduty".to_owned(),
            model: None,
            git: None,
            http: Some(HttpGrant {
                base_url: Url::parse("https://api.pagerduty.com").unwrap(),
                path_prefixes: vec!["/incidents".to_owned()],
                auth: None,
                internal: false,
            }),
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        };
        let documented = json!({
            "name": "pagerduty",
            "http": {
                "baseUrl": "https://api.pagerduty.com/",
                "pathPrefixes": ["/incidents"]
            }
        });
        assert_eq!(
            serde_json::to_value(&unauthenticated).unwrap(),
            documented,
            "an absent auth is omitted"
        );
        assert_eq!(
            serde_json::from_value::<GrantSpec>(documented).unwrap(),
            unauthenticated
        );
    }

    #[test]
    fn revision_ref_accepts_latest_a_bare_id_and_the_pinned_object() {
        let parse = |value| serde_json::from_value::<RevisionRef>(value);
        let r2 = RevisionRef::Pinned(RevisionId::new("r-2").unwrap());
        assert_eq!(parse(json!("latest")).unwrap(), RevisionRef::Latest);
        assert_eq!(parse(json!("r-2")).unwrap(), r2);
        assert_eq!(parse(json!({"pinned": "r-2"})).unwrap(), r2);
        let yaml: RevisionRef = serde_yaml::from_str("r-2").unwrap();
        assert_eq!(yaml, r2);
        let yaml: RevisionRef = serde_yaml::from_str("pinned: r-2").unwrap();
        assert_eq!(yaml, r2);
        // Pinned revisions serialize the canonical way.
        assert_eq!(serde_json::to_value(&r2).unwrap(), json!({"pinned": "r-2"}));
        assert_eq!(
            serde_json::to_value(RevisionRef::Latest).unwrap(),
            json!("latest")
        );
        for bad in [
            json!("r-0"),
            json!("newest"),
            json!({"pinned": "two"}),
            json!({"pinned": "r-2", "extra": 1}),
            json!({}),
            json!(2),
        ] {
            assert!(parse(bad.clone()).is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn org_git_allowlist_defaults_and_needs_no_host_override() {
        let git: GitConfig = serde_json::from_value(json!({"allowedRepos": ["so/*"]})).unwrap();
        assert_eq!(git.allowed_repos, ["so/*"]);
        assert!(git.base_url.is_none());
        let git: GitConfig =
            serde_json::from_value(json!({"baseUrl": "https://gitlab.example"})).unwrap();
        assert!(git.allowed_repos.is_empty());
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
                    "principal": { "claim": "project_path", "prefix": "ci:" },
                    "requiredClaims": { "namespace_path": "seven30*" }
                }
            ],
            "namespaces": { "config": "org-seven30", "tasks": "seven30-tasks" },
            "quotas": { "concurrentTasks": 10, "concurrentSandboxes": 10 },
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
        assert_eq!(
            spec.issuers[1]
                .required_claims
                .as_ref()
                .and_then(|claims| claims.get("namespace_path")),
            Some(&"seven30*".to_owned()),
            "the GitLab issuer carries requiredClaims"
        );
        assert_eq!(spec.quotas.concurrent_tasks(), 10);
        assert_eq!(spec.budget.monthly_usd, Some(500.0));
        assert_eq!(
            spec.git
                .as_ref()
                .unwrap()
                .base_url
                .as_ref()
                .unwrap()
                .as_str(),
            "https://gitlab.home.shdr.ch/"
        );
        assert!(matches!(
            spec.webhooks[1].verify,
            WebhookVerify::HmacSha256 { .. }
        ));
    }

    #[test]
    fn org_spec_token_exchange_is_optional_and_omitted_when_empty() {
        let bare = json!({
            "issuers": [],
            "namespaces": { "config": "org-seven30", "tasks": "seven30-tasks" },
            "storage": { "bucket": "daimyo-seven30" },
            "secrets": { "openbaoPath": "orgs/seven30" }
        });
        let spec: OrgSpec = serde_json::from_value(bare.clone()).unwrap();
        assert!(spec.token_exchange.is_empty());
        let rendered = serde_json::to_value(&spec).unwrap();
        assert!(
            rendered.get("tokenExchange").is_none(),
            "an org without rules stores no tokenExchange"
        );

        let mut with_rules = bare;
        with_rules["tokenExchange"] = json!([{ "from": "meridian", "to": ["deskplane", "pop"] }]);
        let spec: OrgSpec = serde_json::from_value(with_rules).unwrap();
        assert_eq!(
            spec.token_exchange,
            vec![TokenExchangeRule {
                from: "meridian".to_owned(),
                to: vec!["deskplane".to_owned(), "pop".to_owned()],
            }]
        );
        assert_eq!(
            serde_json::to_value(&spec).unwrap()["tokenExchange"],
            json!([{ "from": "meridian", "to": ["deskplane", "pop"] }])
        );
    }

    #[test]
    fn token_exchange_rules_refuse_daimyo_and_empty_audiences() {
        let rule = |from: &str, to: &[&str]| TokenExchangeRule {
            from: from.to_owned(),
            to: to.iter().map(|to| (*to).to_owned()).collect(),
        };
        let valid = rule("meridian", &["deskplane", "pop"]);
        assert!(valid.validate().is_ok());
        assert!(valid.permits("meridian", "deskplane"));
        assert!(valid.permits("meridian", "pop"));
        assert!(!valid.permits("meridian", "other"));
        assert!(!valid.permits("deskplane", "pop"));
        assert!(!valid.permits("meridian", "meridian"));

        assert!(rule("", &["pop"]).validate().is_err());
        assert!(rule("meridian", &[]).validate().is_err());
        assert!(rule("meridian", &[""]).validate().is_err());
        let into_daimyo = rule("meridian", &["pop", "daimyo"]);
        assert!(into_daimyo.validate().unwrap_err().contains("daimyo"));
        // An invalid rule permits nothing, its other audiences included.
        assert!(!into_daimyo.permits("meridian", "daimyo"));
        assert!(!into_daimyo.permits("meridian", "pop"));
    }

    #[test]
    fn org_spec_litellm_team_is_optional() {
        let mut value = json!({
            "issuers": [],
            "namespaces": { "config": "org-seven30", "tasks": "seven30-tasks" },
            "storage": { "bucket": "daimyo-seven30" },
            "secrets": { "openbaoPath": "orgs/seven30" }
        });
        let spec: OrgSpec = serde_json::from_value(value.clone()).unwrap();
        assert!(spec.litellm.is_none());
        let rendered = serde_json::to_value(&spec).unwrap();
        assert!(
            rendered.get("litellm").is_none(),
            "litellm must be omitted when unset"
        );

        value["litellm"] = json!({ "team": "seven30" });
        let spec: OrgSpec = serde_json::from_value(value).unwrap();
        assert_eq!(spec.litellm.unwrap().team, "seven30");
        assert!(
            serde_json::from_value::<OrgLitellm>(json!({})).is_err(),
            "litellm without a team is not a configuration"
        );
    }

    #[test]
    fn org_spec_git_is_optional() {
        let spec: OrgSpec = serde_json::from_value(json!({
            "issuers": [],
            "namespaces": { "config": "org-seven30", "tasks": "seven30-tasks" },
            "storage": { "bucket": "daimyo-seven30" },
            "secrets": { "openbaoPath": "orgs/seven30" }
        }))
        .unwrap();
        assert!(spec.git.is_none());
        let rendered = serde_json::to_value(&spec).unwrap();
        assert!(rendered["git"].is_null(), "git must be omitted when unset");
    }

    #[test]
    fn git_identity_defaults_to_org_token_and_accepts_per_agent() {
        let legacy: GitConfig = serde_json::from_value(json!({})).unwrap();
        assert_eq!(legacy.identity, GitIdentityMode::OrgToken);
        let per_agent: GitConfig = serde_json::from_value(json!({"identity": "perAgent"})).unwrap();
        assert_eq!(per_agent.identity, GitIdentityMode::PerAgent);
        assert_eq!(
            serde_json::to_value(per_agent).unwrap()["identity"],
            "perAgent"
        );
        assert!(serde_json::from_value::<GitConfig>(json!({"identity": "other"})).is_err());
    }

    #[test]
    fn config_bundle_is_append_only_versions() {
        let sha = "a".repeat(64);
        let spec: ConfigBundleSpec = serde_json::from_value(json!({
            "versions": [
                { "version": 1, "contents": { "prompt": "one" } },
                { "version": 2, "contents": { "prompt": "two" } },
                {
                    "version": 3,
                    "storage": {
                        "key": format!("bundles/demo/{sha}.json"),
                        "sha256": sha,
                        "skills": ["alpha", "beta"]
                    }
                }
            ]
        }))
        .unwrap();
        assert_eq!(spec.versions.len(), 3);
        assert_eq!(spec.versions[1].contents.as_ref().unwrap()["prompt"], "two");
        assert!(spec.versions[1].storage.is_none());
        assert!(spec.versions[2].contents.is_none());
        let storage = spec.versions[2].storage.as_ref().unwrap();
        assert_eq!(storage.key, format!("bundles/demo/{sha}.json"));
        assert_eq!(storage.sha256, sha);
        assert_eq!(storage.skills, vec!["alpha", "beta"]);
        let rendered = serde_json::to_value(&spec).unwrap();
        assert!(rendered["versions"][1].get("storage").is_none());
        assert!(rendered["versions"][2].get("contents").is_none());
    }

    #[test]
    fn namespaces_and_labels_follow_the_convention() {
        let org = OrgName::new("seven30").unwrap();
        let project = ProjectName::new("marrow").unwrap();
        let agent = AgentName::new("marrow").unwrap();
        assert_eq!(config_namespace(&org), "org-seven30");
        assert_eq!(tasks_namespace(&org), "seven30-tasks");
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
        assert!(spec.image_source_is_ready());
        assert_eq!(spec.default_ttl.as_secs(), 3600);
        assert_eq!(spec.max_ttl.as_secs(), 86_400);
        assert!(spec.env.is_empty());
        let with_env: SandboxClassSpec = serde_json::from_value(json!({
            "image": "registry.example/daimyo/shell@sha256:abcd",
            "resources": { "cpu": "500m", "memory": "1Gi", "workspace": "2Gi" },
            "defaultTtl": "1h",
            "maxTtl": "24h",
            "env": {
                "HTTP_PROXY": "http://proxy.internal:3128",
                "HTTPS_PROXY": "http://proxy.internal:3128"
            }
        }))
        .unwrap();
        assert_eq!(
            with_env.env.get("HTTP_PROXY").map(String::as_str),
            Some("http://proxy.internal:3128")
        );
        assert!(
            !SandboxClassSpec {
                egress: Vec::new(),
                image: Some("registry.example/daimyo/shell:latest".to_owned()),
                ..spec.clone()
            }
            .image_is_digest()
        );
        // A repository class: ready from a non-empty repository, no `image`.
        let repository: SandboxClassSpec = serde_json::from_value(json!({
            "imageRepository": "registry.example/daimyo/shell",
            "resources": { "cpu": "500m", "memory": "1Gi", "workspace": "2Gi" },
            "defaultTtl": "1h",
            "maxTtl": "24h"
        }))
        .unwrap();
        assert!(repository.image.is_none());
        assert!(repository.image_source_is_ready());
        assert_eq!(
            serde_json::to_value(&repository).unwrap()["imageRepository"],
            "registry.example/daimyo/shell"
        );
        // Both or neither is not ready.
        let both = SandboxClassSpec {
            egress: Vec::new(),
            image_repository: Some("registry.example/daimyo/shell".to_owned()),
            ..spec.clone()
        };
        assert!(!both.image_source_is_ready());
        let neither = SandboxClassSpec {
            egress: Vec::new(),
            image: None,
            ..spec
        };
        assert!(!neither.image_source_is_ready());
    }

    #[test]
    fn sandbox_class_crd_rejects_both_or_neither_image_source() {
        use kube::CustomResourceExt as _;
        let crd = serde_json::to_value(SandboxClass::crd()).unwrap();
        let spec = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"];
        assert_eq!(spec["properties"]["image"]["type"], "string");
        assert_eq!(spec["properties"]["imageRepository"]["type"], "string");
        assert!(
            spec.get("required").is_none_or(|required| {
                !required
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|field| field == "image" || field == "imageRepository")
            }),
            "neither image field is individually required: {spec}"
        );
        let validations = spec["x-kubernetes-validations"].as_array().unwrap();
        assert_eq!(validations.len(), 1);
        assert!(
            validations[0]["rule"]
                .as_str()
                .unwrap()
                .contains("imageRepository"),
            "the CEL rule names both fields: {validations:?}"
        );
    }

    #[test]
    fn sessions_spec_uses_the_11a1_shape() {
        let spec: SessionsSpec = serde_json::from_value(json!({
            "enabled": true,
            "idleTtl": "10m",
            "maxLifetime": "7d"
        }))
        .unwrap();
        assert!(spec.is_enabled());
        assert_eq!(spec.idle_ttl().as_secs(), 600);
        assert_eq!(spec.max_lifetime().as_secs(), 7 * 86_400);
        let rendered = serde_json::to_value(&spec).unwrap();
        assert_eq!(
            rendered,
            json!({"enabled": true, "idleTtl": "10m", "maxLifetime": "7d"})
        );

        let defaults = SessionsSpec {
            enabled: true,
            idle_ttl: None,
            max_lifetime: None,
            background_jobs: false,
            budget_usd: None,
            machine: None,
        };
        assert_eq!(defaults.idle_ttl().as_secs(), 600);
        assert_eq!(defaults.max_lifetime().as_secs(), 7 * 86_400);
        let rendered = serde_json::to_value(&defaults).unwrap();
        assert_eq!(rendered, json!({"enabled": true}));
        assert!(!spec.background_jobs);
        assert!(spec.budget_usd.is_none());

        let enabled: SessionsSpec = serde_json::from_value(json!({
            "enabled": true,
            "backgroundJobs": true,
            "budgetUsd": 2.5
        }))
        .unwrap();
        assert!(enabled.background_jobs);
        assert_eq!(enabled.budget_usd, Some(2.5));
        let rendered = serde_json::to_value(&enabled).unwrap();
        assert_eq!(rendered["backgroundJobs"], true);
        assert_eq!(rendered["budgetUsd"], 2.5);

        let disabled = SessionsSpec::default();
        assert!(!disabled.is_enabled());
    }

    #[test]
    fn concurrent_sessions_quota_defaults_to_five() {
        let quotas = Quotas::default();
        assert_eq!(quotas.concurrent_tasks(), 10);
        assert_eq!(quotas.concurrent_sessions(), 5);
        let quotas = Quotas {
            concurrent_sessions: Some(2),
            ..Default::default()
        };
        assert_eq!(quotas.concurrent_sessions(), 2);
        let rendered = serde_json::to_value(&quotas).unwrap();
        assert_eq!(rendered["concurrentSessions"], 2);
    }

    /// The §6.3 example, verbatim. `schedules` (M8) is not modeled yet and is
    /// ignored. kubectl and the apiserver speak JSON, so the YAML is read
    /// into a JSON value first, as `kubectl apply` would send it (serde_yaml
    /// expects YAML tags for externally tagged enums such as `auth`).
    const RESEARCHER: &str = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata: { name: researcher, namespace: org-personal }
spec:
  project: personal
  harness:
    kind: claude-code          # claude-code | omp
    model: opus                # model alias resolved by the model grant (LiteLLM)
    systemPrompt: |            # or { configMap: name, key: prompt.md }
      You research topics and write cited reports.
    skills: [deep-research]    # files under skills/ in the referenced ConfigBundle version
    tools: { bash: true, files: true, web: true }   # harness built-ins to enable
    maxTurns: 200
  operations:
    - name: ask                # input {prompt, files?}; output {text, artifacts?}
      deadline: 2h
  grants:
    - name: models
      model: { models: [opus], budgetUsd: 5 }
    - name: web
      mcp: { url: http://web-mcp.example.svc:8000/mcp, tools: [search, fetch] }   # any MCP server; no auth: network policy protects it
  sessions: { enabled: true }
  schedules: []
"#;

    /// Parses an `Agent` manifest the way `kubectl apply` submits it.
    fn agent_from_yaml(yaml: &str) -> Agent {
        let value: Value = serde_yaml::from_str(yaml).unwrap();
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn harness_agent_round_trips_the_6_3_example() {
        let agent = agent_from_yaml(RESEARCHER);
        assert_eq!(agent.metadata.name.as_deref(), Some("researcher"));
        assert_eq!(agent.metadata.namespace.as_deref(), Some("org-personal"));
        let spec = &agent.spec;
        let harness = spec.harness.as_ref().expect("harness is set");
        assert_eq!(harness.kind, HarnessKind::ClaudeCode);
        assert_eq!(harness.model, "opus");
        assert_eq!(
            harness.system_prompt,
            Some(PromptSource::Inline(
                "You research topics and write cited reports.\n".to_owned()
            ))
        );
        assert_eq!(harness.skills, ["deep-research"]);
        assert_eq!(
            harness.tools,
            HarnessTools {
                bash: HarnessTool::Toggle(true),
                files: HarnessTool::Toggle(true),
                web: HarnessTool::Toggle(true),
                ..HarnessTools::default()
            }
        );
        assert_eq!(
            harness.tools.policy_entries(),
            [
                ToolPolicyEntry {
                    name: "bash".into(),
                    policy: crate::tool_policy::ToolPolicy::Allow,
                    when: None,
                    read_only: false,
                },
                ToolPolicyEntry {
                    name: "files".into(),
                    policy: crate::tool_policy::ToolPolicy::Allow,
                    when: None,
                    read_only: false,
                },
                ToolPolicyEntry {
                    name: "web".into(),
                    policy: crate::tool_policy::ToolPolicy::Allow,
                    when: None,
                    read_only: false,
                },
            ],
            "enabled `true` groups are allow entries"
        );
        assert_eq!(harness.max_turns, Some(200));
        assert_eq!(spec.image, None);
        assert_eq!(spec.contract, "v1", "contract defaults to v1");
        assert_eq!(spec.resources, Resources::default());
        assert_eq!(spec.config, None);
        assert_eq!(spec.operations[0].deadline.unwrap().as_secs(), 7200);
        assert_eq!(
            spec.grants[1].mcp.as_ref().unwrap().tools.as_deref(),
            Some(
                &[
                    McpTool::Plain("search".to_owned()),
                    McpTool::Plain("fetch".to_owned())
                ][..]
            ),
            "a plain tool name is the allowlist shorthand"
        );
        assert_eq!(
            spec.grants[1].mcp.as_ref().unwrap().auth,
            None,
            "the example's MCP server takes no client auth"
        );

        let rendered = serde_yaml::to_string(&serde_json::to_value(&agent).unwrap()).unwrap();
        let reparsed = agent_from_yaml(&rendered);
        assert_eq!(reparsed.spec, agent.spec, "the CR round-trips");
        let json = serde_json::to_value(&agent.spec).unwrap();
        assert!(json.get("image").is_none(), "an absent image stays absent");
        assert_eq!(json["harness"]["kind"], "claude-code");
        assert_eq!(json["harness"]["maxTurns"], 200);
    }

    #[test]
    fn git_author_round_trips_and_stays_absent_when_unset() {
        let mut agent = agent_from_yaml(RESEARCHER);
        assert_eq!(agent.spec.git, None);
        let json = serde_json::to_value(&agent.spec).unwrap();
        assert!(json.get("git").is_none(), "an unset git stays absent");

        let json = {
            let mut json = json;
            json["git"] = serde_json::json!({
                "author": {"name": "Cicada", "email": "cicada@noreply.shdr.ch"}
            });
            json
        };
        let reparsed: AgentSpec = serde_json::from_value(json.clone()).unwrap();
        agent.spec.git = Some(AgentGit {
            author: Some(GitAuthor {
                name: "Cicada".to_owned(),
                email: "cicada@noreply.shdr.ch".to_owned(),
            }),
        });
        assert_eq!(reparsed, agent.spec);
        assert_eq!(serde_json::to_value(&reparsed).unwrap(), json);

        let empty: AgentGit = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(empty.author, None);
        assert_eq!(
            serde_json::to_value(&empty).unwrap(),
            serde_json::json!({}),
            "an unset author stays absent"
        );
    }

    #[test]
    fn harness_image_round_trips_and_stays_absent_when_unset() {
        let mut agent = agent_from_yaml(RESEARCHER);
        assert_eq!(agent.spec.harness.as_ref().unwrap().image, None);
        let json = serde_json::to_value(&agent.spec).unwrap();
        assert!(
            json["harness"].get("image").is_none(),
            "an absent harness image stays absent"
        );

        let image = "registry.example/ivy@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        agent.spec.harness.as_mut().unwrap().image = Some(image.to_owned());
        let json = serde_json::to_value(&agent.spec).unwrap();
        assert_eq!(json["harness"]["image"], image);
        let reparsed: AgentSpec = serde_json::from_value(json).unwrap();
        assert_eq!(reparsed, agent.spec, "harness.image round-trips");
    }

    #[test]
    fn harness_system_prompt_accepts_a_configmap_ref() {
        let harness: HarnessSpec = serde_json::from_value(json!({
            "kind": "claude-code",
            "model": "moira/strong",
            "systemPrompt": { "configMap": "researcher", "key": "prompt.md" }
        }))
        .unwrap();
        assert_eq!(
            harness.system_prompt,
            Some(PromptSource::ConfigMap(ConfigMapKey {
                config_map: "researcher".to_owned(),
                key: "prompt.md".to_owned(),
            }))
        );
        assert_eq!(harness.system_prompt_mode, SystemPromptMode::Append);
        assert_eq!(harness.timezone, None);
        assert_eq!(harness.tools, HarnessTools::default(), "tools default off");
        let serialized = serde_json::to_value(&harness).unwrap();
        assert!(
            serialized.get("systemPromptMode").is_none(),
            "default append mode is omitted when serializing"
        );
        assert!(serialized.get("timezone").is_none());
    }

    #[test]
    fn harness_system_prompt_mode_replace_and_timezone_round_trip() {
        let harness: HarnessSpec = serde_json::from_value(json!({
            "kind": "omp",
            "model": "moira/strong",
            "systemPrompt": "You are Orion.",
            "systemPromptMode": "replace",
            "timezone": "America/Toronto"
        }))
        .unwrap();
        assert_eq!(harness.system_prompt_mode, SystemPromptMode::Replace);
        assert_eq!(harness.timezone.as_deref(), Some("America/Toronto"));
        let serialized = serde_json::to_value(&harness).unwrap();
        assert_eq!(serialized["systemPromptMode"], "replace");
        assert_eq!(serialized["timezone"], "America/Toronto");
        let reparsed: HarnessSpec = serde_json::from_value(serialized).unwrap();
        assert_eq!(reparsed, harness);
    }

    #[test]
    fn harness_temperature_and_reasoning_effort_round_trip() {
        let harness: HarnessSpec = serde_json::from_value(json!({
            "kind": "molecule",
            "model": "moira/strong",
            "temperature": 0.0,
            "reasoningEffort": "high"
        }))
        .unwrap();
        assert_eq!(harness.temperature, Some(0.0));
        assert_eq!(harness.reasoning_effort.as_deref(), Some("high"));
        let serialized = serde_json::to_value(&harness).unwrap();
        assert_eq!(serialized["temperature"], json!(0.0));
        assert_eq!(serialized["reasoningEffort"], "high");
        let reparsed: HarnessSpec = serde_json::from_value(serialized).unwrap();
        assert_eq!(reparsed, harness);

        let bare: HarnessSpec = serde_json::from_value(json!({
            "kind": "molecule",
            "model": "moira/strong"
        }))
        .unwrap();
        let bare_json = serde_json::to_value(&bare).unwrap();
        assert!(bare_json.get("temperature").is_none());
        assert!(bare_json.get("reasoningEffort").is_none());
    }

    #[test]
    fn harness_plan_round_trips_and_omits_when_absent() {
        let bare: HarnessSpec = serde_json::from_value(json!({
            "kind": "molecule",
            "model": "moira/strong"
        }))
        .unwrap();
        assert_eq!(bare.plan, None);
        assert!(serde_json::to_value(&bare).unwrap().get("plan").is_none());

        let disabled: HarnessSpec = serde_json::from_value(json!({
            "kind": "molecule",
            "model": "moira/strong",
            "plan": false
        }))
        .unwrap();
        assert_eq!(disabled.plan, Some(false));
        let rendered = serde_json::to_value(&disabled).unwrap();
        assert_eq!(rendered["plan"], json!(false));
        assert_eq!(
            serde_json::from_value::<HarnessSpec>(rendered).unwrap(),
            disabled
        );
    }

    #[test]
    fn duration_parse_rejects_overflow() {
        assert!(Duration::parse("18446744073709551615m").is_err());
        assert!(Duration::parse("99999999999999999999s").is_err());
        assert!(Duration::parse("307445734561825860d").is_err());
        assert_eq!(Duration::parse("2h").unwrap().as_secs(), 7200);
    }

    #[test]
    fn harness_model_slots_round_trip_and_default_absent() {
        let harness: HarnessSpec = serde_json::from_value(json!({
            "kind": "claude-code",
            "model": "moira/strong",
            "models": { "small": "moira/smol", "subagent": "moira/smol" }
        }))
        .unwrap();
        assert_eq!(harness.models.small.as_deref(), Some("moira/smol"));
        assert_eq!(
            harness.models.subagent.as_ref().map(ModelRoute::model),
            Some("moira/smol")
        );
        assert_eq!(harness.models.compaction, None);
        assert_eq!(
            harness.models.filled().collect::<Vec<_>>(),
            [
                (HarnessModelSlot::Small, "moira/smol"),
                (HarnessModelSlot::Subagent, "moira/smol"),
            ]
        );
        let rendered = serde_json::to_value(&harness).unwrap();
        assert_eq!(
            rendered["models"],
            json!({ "small": "moira/smol", "subagent": "moira/smol" })
        );
        assert_eq!(
            serde_json::from_value::<HarnessSpec>(rendered).unwrap(),
            harness
        );
        let bare: HarnessSpec = serde_json::from_value(json!({
            "kind": "claude-code",
            "model": "moira/strong"
        }))
        .unwrap();
        assert!(bare.models.is_empty(), "absent slots default empty");
        let rendered = serde_json::to_value(&bare).unwrap();
        assert!(rendered.get("models").is_none(), "empty slots stay absent");
    }

    #[test]
    fn harness_kind_knows_its_model_slots() {
        assert_eq!(
            HarnessModelSlot::ALL.map(|slot| slot.as_str()),
            ["small", "subagent", "compaction", "decision"]
        );
        assert!(HarnessKind::ClaudeCode.supports(HarnessModelSlot::Small));
        assert!(HarnessKind::ClaudeCode.supports(HarnessModelSlot::Subagent));
        assert!(
            !HarnessKind::ClaudeCode.supports(HarnessModelSlot::Compaction),
            "Claude Code 2.1.123 compacts on the conversation model"
        );
        assert!(
            HarnessKind::Omp.supports(HarnessModelSlot::Small)
                && HarnessKind::Omp.supports(HarnessModelSlot::Subagent)
                && HarnessKind::Omp.supports(HarnessModelSlot::Compaction),
            "omp 18.8.7 has smol/task roles and compactionModel"
        );
        assert!(
            HarnessKind::Strands.supports(HarnessModelSlot::Small)
                && HarnessKind::Strands.supports(HarnessModelSlot::Subagent)
                && HarnessKind::Strands.supports(HarnessModelSlot::Compaction),
            "strands supports small, subagent and compaction slots"
        );
        assert!(
            HarnessModelSlot::ALL
                .iter()
                .all(|slot| HarnessKind::Molecule.supports(*slot)
                    == (*slot != HarnessModelSlot::Small)),
            "Molecule supports subagent, compaction and decision roles"
        );
    }

    #[test]
    fn agent_crd_admits_harness_agents() {
        use kube::CustomResourceExt;
        let crd = serde_json::to_value(Agent::crd()).unwrap();
        let spec = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"];
        let required: Vec<&str> = spec["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect();
        assert_eq!(required, ["project"], "only project is required");
        let harness = &spec["properties"]["harness"];
        assert_eq!(
            harness["properties"]["kind"]["enum"],
            json!(["claude-code", "omp", "molecule", "strands", "agy"])
        );
        assert_eq!(
            harness["properties"]["systemPrompt"]["x-kubernetes-preserve-unknown-fields"],
            true
        );
        let models = &harness["properties"]["models"];
        assert_eq!(
            models["properties"]["small"]["type"], "string",
            "harness.models.small is declared in the CRD"
        );
        for role in ["primary", "subagent", "compaction", "decision"] {
            assert_eq!(
                models["properties"][role]["x-kubernetes-preserve-unknown-fields"],
                true
            );
        }
        assert_eq!(
            harness["properties"]["image"]["type"], "string",
            "harness.image is a plain string, digest-checked at compile time"
        );
    }

    #[test]
    fn served_operations_apply_the_harness_defaults() {
        let agent = agent_from_yaml(RESEARCHER);
        let mut spec = agent.spec;
        spec.operations.clear();
        let served = spec.served_operations();
        assert_eq!(served.len(), 1);
        assert_eq!(served[0].name.as_str(), "ask");
        assert_eq!(
            served[0].input_schema.as_ref().unwrap().inline(),
            Some(&HarnessSpec::ask_input_schema())
        );
        assert_eq!(
            served[0].output_schema.as_ref().unwrap().inline(),
            Some(&HarnessSpec::text_output_schema())
        );

        spec.operations = serde_json::from_value(json!([
            { "name": "summarize", "promptTemplate": "'Summarize ' + input.url" }
        ]))
        .unwrap();
        let served = spec.served_operations();
        assert_eq!(
            served[0].input_schema.as_ref().unwrap().inline(),
            Some(&json!({ "type": "object" })),
            "a templated operation takes any object"
        );

        spec.harness = None;
        assert_eq!(
            spec.served_operations(),
            spec.operations,
            "image agents serve their operations as declared"
        );
    }
}

/// `Workflow` spec (§6.1, §11): a graph of steps, an input schema and triggers.
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "Workflow",
    namespaced = true,
    status = "Status",
    shortname = "dwf"
)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowSpec {
    /// Optional named signal schemas (direct schema or schema wrapper).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub signals: BTreeMap<String, FreeformJson>,
    /// Project the workflow belongs to.
    pub project: ProjectName,
    /// Input schema the workflow run validates against (§11.1).
    pub input: WorkflowInput,
    /// Event triggers that start a workflow run (§11.2).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub triggers: Vec<WorkflowTrigger>,
    /// Cron schedules (section 12.6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schedules: Vec<ScheduleSpec>,
    /// Deadline for the whole workflow run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
    /// External HTTP and MCP grants available to `call` steps in this workflow.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<GrantSpec>,
    /// The step graph, executed in order (§11.1).
    ///
    /// Absent on a script workflow, which carries [`Self::script`] instead
    /// (§11.5). Exactly one of the two is set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<WorkflowStep>,
    /// The script body of a script workflow (§11.5), instead of `steps`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<ScriptWorkflow>,
}

impl WorkflowSpec {
    /// Every CEL expression in the spec, as `(path, source)`.
    ///
    /// Paths name the expression's place (`triggers[0].filter`,
    /// `steps.triage.steps.file.condition`) so a compile error can be reported
    /// against it (§11, W1).
    pub fn cel_expressions(&self) -> Vec<(String, &str)> {
        let mut out = Vec::new();
        for (index, trigger) in self.triggers.iter().enumerate() {
            if let Some(filter) = &trigger.filter {
                out.push((format!("triggers[{index}].filter"), filter.as_str()));
            }
            if let Some(input) = &trigger.input {
                out.push((format!("triggers[{index}].input"), input.as_str()));
            }
            if let Some(key) = &trigger.key {
                out.push((format!("triggers[{index}].key"), key.as_str()));
            }
            if let Some(crate::trigger_source::TriggerSource::ObservedRead(obs)) = &trigger.source {
                out.push((
                    format!("triggers[{index}].source.identity"),
                    obs.identity.as_str(),
                ));
                if let Some(project) = &obs.project {
                    out.push((
                        format!("triggers[{index}].source.project"),
                        project.as_str(),
                    ));
                }
            }
            if let Some(hb) = &trigger.heartbeat {
                if let Some(check) = &hb.check {
                    out.push((
                        format!("triggers[{index}].heartbeat.check.predicate"),
                        check.predicate.as_str(),
                    ));
                }
                if let Some(inact) = &hb.inactivity {
                    if let Some(filter) = &inact.progress.filter {
                        out.push((
                            format!("triggers[{index}].heartbeat.inactivity.progress.filter"),
                            filter.as_str(),
                        ));
                    }
                    if let Some(recheck) = &inact.recheck {
                        out.push((
                            format!("triggers[{index}].heartbeat.inactivity.recheck.predicate"),
                            recheck.predicate.as_str(),
                        ));
                    }
                }
            }
        }
        for (index, schedule) in self.schedules.iter().enumerate() {
            if let Some(input) = &schedule.input {
                out.push((format!("schedules[{index}].input"), input.as_str()));
            }
        }
        for step in &self.steps {
            step.collect_cel(&format!("steps.{}", step.id), &mut out);
        }
        out
    }

    /// Every board and swarm result schema declared in the workflow graph, paired with
    /// its role path for controller validation.
    pub fn swarm_output_schemas(&self) -> Vec<(String, &Value)> {
        let mut out = Vec::new();
        for step in &self.steps {
            step.collect_swarm_output_schemas(&format!("steps.{}", step.id), &mut out);
        }
        out
    }

    /// Checks the graph shape: at least one step, unique ids among siblings,
    /// and `map`/`loop` limits that are usable (§11.1).
    ///
    /// # Errors
    ///
    /// Returns the first shape error, naming the step path it was found at.
    pub fn validate(&self) -> Result<(), String> {
        for (index, trigger) in self.triggers.iter().enumerate() {
            let source = trigger
                .resolved_source()
                .map_err(|err| format!("triggers[{index}]: {err}"))?;
            if matches!(
                source,
                crate::trigger_source::TriggerSource::McpEvent(_)
                    | crate::trigger_source::TriggerSource::ObservedRead(_)
            ) {
                return Err(format!(
                    "triggers[{index}]: MCP and observedRead sources are not supported on Workflow triggers (no agent grant binding)"
                ));
            }
            if source.nats_subject().is_some() && trigger.heartbeat.is_some() {
                return Err(format!(
                    "triggers[{index}].heartbeat: heartbeat policy is not supported on NATS workflow triggers"
                ));
            }
            let issues = crate::trigger_source::validate_source_syntax(&source);
            if let Some(first) = issues.into_iter().next() {
                return Err(format!("triggers[{index}]: {first}"));
            }
            if let Some(hb) = &trigger.heartbeat {
                if hb.check.is_some()
                    || hb
                        .inactivity
                        .as_ref()
                        .and_then(|i| i.recheck.as_ref())
                        .is_some()
                {
                    return Err(format!(
                        "triggers[{index}].heartbeat: check and inactivity.recheck require an agent grant binding and are not supported on Workflow triggers"
                    ));
                }
                let issues = crate::trigger_source::validate_heartbeat_policy(hb);
                if let Some(first) = issues.into_iter().next() {
                    return Err(format!("triggers[{index}].heartbeat: {first}"));
                }
            }
            if trigger.on_overlap == Some(TriggerOverlap::Signal)
                && (trigger.key.is_none()
                    || trigger.signal_name.as_deref().is_none_or(str::is_empty))
            {
                return Err(format!(
                    "triggers[{index}] signal requires key and signalName"
                ));
            }
            if let Some(max_events) = trigger.batch_max_events
                && !(1..=MAX_BATCH_MAX_EVENTS).contains(&max_events)
            {
                return Err(format!(
                    "triggers[{index}].batchMaxEvents must be between 1 and {MAX_BATCH_MAX_EVENTS}, got {max_events}"
                ));
            }
        }
        let mut grants = BTreeMap::new();
        for grant in &self.grants {
            if grant.name.trim().is_empty() {
                return Err("workflow grant has an empty name".to_owned());
            }
            if grants.insert(grant.name.as_str(), grant).is_some() {
                return Err(format!("workflow grant {:?} is declared twice", grant.name));
            }
            let total_kinds = usize::from(grant.model.is_some())
                + usize::from(grant.git.is_some())
                + usize::from(grant.http.is_some())
                + usize::from(grant.mcp.is_some())
                + usize::from(grant.s3.is_some())
                + usize::from(grant.tunnel.is_some())
                + usize::from(grant.kubernetes.is_some());
            if total_kinds != 1 || (grant.http.is_none() && grant.mcp.is_none()) {
                return Err(format!(
                    "workflow grant {:?} must declare exactly one of `http` or `mcp`",
                    grant.name
                ));
            }
        }
        match (self.steps.is_empty(), self.script.as_ref()) {
            (true, None) => return Err("workflow has neither steps nor a script".to_owned()),
            (false, Some(_)) => return Err("workflow has both steps and a script".to_owned()),
            (false, None) => validate_siblings("steps", &self.steps, &grants)?,
            (true, Some(script)) => script.validate()?,
        }
        Ok(())
    }

    /// Whether this workflow runs as a script instead of a graph (§11.5).
    pub fn is_script(&self) -> bool {
        self.script.is_some()
    }
}

/// A script workflow body (§11.5): orchestration written as code.
///
/// `source` is inline code or a ConfigMap key the controller resolves into
/// the mirrored spec, the way approval forms are. The engine runs it as the
/// `job` of the built-in `workflow-runner` agent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScriptWorkflow {
    /// The script source.
    pub source: ScriptSource,
    /// The language the source is written in. Absent means TypeScript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<ScriptLanguage>,
    /// Phases the script may enter with `phase(name, fn)` (§11.5).
    ///
    /// Absent means the script may enter any phase. An empty list forbids
    /// every `phase()` call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phases: Option<Vec<String>>,
    /// Max concurrent child tasks (§11.5). Absent means 16.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
}

impl ScriptWorkflow {
    /// The language the runner executes, defaulting to TypeScript.
    pub fn language(&self) -> ScriptLanguage {
        self.language.unwrap_or_default()
    }

    /// The concurrency cap, defaulting to 16 (§11.5).
    pub fn concurrency(&self) -> u32 {
        self.concurrency.unwrap_or(DEFAULT_SCRIPT_CONCURRENCY)
    }

    /// Checks the script body: source size, phase names, concurrency (§11.5).
    fn validate(&self) -> Result<(), String> {
        let code = self.source.code();
        if code.len() > SCRIPT_SOURCE_MAX_BYTES {
            return Err(format!(
                "script source is {} bytes, the limit is {SCRIPT_SOURCE_MAX_BYTES}",
                code.len()
            ));
        }
        if code.trim().is_empty() {
            return Err("script source is empty".to_owned());
        }
        if let Some(phases) = &self.phases {
            let mut seen = std::collections::BTreeSet::new();
            for phase in phases {
                if phase.is_empty() || phase.contains('/') || phase.contains('.') {
                    return Err(format!(
                        "script phase name {phase:?} is not a single path segment"
                    ));
                }
                if !seen.insert(phase) {
                    return Err(format!("script phase {phase:?} is declared twice"));
                }
            }
        }
        if self.concurrency() == 0 {
            return Err("script concurrency must be at least 1".to_owned());
        }
        Ok(())
    }
}

/// The largest script source a workflow may carry (§11.5: 256 KiB).
pub const SCRIPT_SOURCE_MAX_BYTES: usize = 256 * 1024;

/// The default cap on concurrent child tasks of one script (§11.5).
pub const DEFAULT_SCRIPT_CONCURRENCY: u32 = 16;

/// The most calls one script run may make (§11.5).
pub const SCRIPT_CALLS_MAX: u32 = 10_000;

/// The language a script workflow is written in (§11.5).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum ScriptLanguage {
    /// TypeScript, run by Bun.
    #[default]
    Typescript,
    /// Python, run by the image's interpreter.
    Python,
}

/// Where a script's source comes from (§11.5).
///
/// A ConfigMap reference is resolved into inline code by the controller
/// before the spec is mirrored, so the engine only ever sees [`Self::Code`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScriptSource {
    /// Inline source.
    Code {
        /// The source text.
        code: String,
    },
    /// A key of a ConfigMap in the workflow's `org-<org>` namespace.
    ConfigMap(ConfigMapKey),
}

impl ScriptSource {
    /// The inline source, or an empty string for an unresolved ConfigMap ref.
    pub fn code(&self) -> &str {
        match self {
            Self::Code { code } => code,
            Self::ConfigMap(_) => "",
        }
    }
}

impl schemars::JsonSchema for ScriptSource {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ScriptSource".into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        serde_json::from_value(serde_json::json!({
            "oneOf": [
                {
                    "type": "object",
                    "properties": {"code": {"type": "string", "description": "Inline script source."}},
                    "required": ["code"],
                    "additionalProperties": false
                },
                {
                    "type": "object",
                    "properties": {
                        "configMap": {"type": "string"},
                        "key": {"type": "string"}
                    },
                    "required": ["configMap", "key"],
                    "additionalProperties": false,
                    "description": "A key of a ConfigMap in the workflow's namespace."
                }
            ]
        }))
        .expect("schema")
    }
}

/// The workflow's input declaration (§11.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WorkflowInput {
    /// JSON Schema the workflow run input is validated against.
    pub schema: FreeformJson,
}

/// Default maximum number of events coalesced into a single trigger batch when
/// [`WorkflowTrigger::batch_window`] is set.
pub const DEFAULT_BATCH_MAX_EVENTS: u32 = 50;

/// Maximum permitted value for [`WorkflowTrigger::batch_max_events`].
pub const MAX_BATCH_MAX_EVENTS: u32 = 500;

/// What a keyed workflow trigger does when a run for the same key is still active.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TriggerOverlap {
    /// Deliver to the current key holder.
    Signal,
    /// Retry once the key becomes free.
    Defer,
    /// Skip the event while a run for the same key is still active.
    #[default]
    Skip,
    /// Defer the event (leave unacknowledged for redelivery) until the active run finishes.
    Queue,
}

/// A trigger starting a workflow run from an event (§11.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowTrigger {
    /// Inbox name used on overlap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_name: Option<String>,
    /// NATS subject shorthand (mutually exclusive with `source`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Typed event or observed-read source (mutually exclusive with `subject`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<crate::trigger_source::TriggerSource>,
    /// CEL filter deciding whether to start a workflow run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// CEL expression building the workflow input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// Optional CEL expression over `event` producing a per-key lock/cooldown key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Behaviour while a workflow run for the same `key` is still active; `skip` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_overlap: Option<TriggerOverlap>,
    /// Minimum duration after a run starts before another run for the same `key` may start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown: Option<Duration>,
    /// Optional durable debounce/batching window (e.g. `"30s"`) coalescing
    /// matching events with the same `key` into one workflow run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_window: Option<Duration>,
    /// Maximum number of events coalesced before flushing a batch early
    /// (default 50 when `batchWindow` is set; must be 1..=500).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_max_events: Option<u32>,
    /// Optional heartbeat, inactivity, budget, and pre-admission check policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat: Option<crate::trigger_source::HeartbeatPolicy>,
}

impl WorkflowTrigger {
    /// Effective maximum events per batch, defaulting to [`DEFAULT_BATCH_MAX_EVENTS`].
    pub fn max_batch_events(&self) -> u32 {
        self.batch_max_events.unwrap_or(DEFAULT_BATCH_MAX_EVENTS)
    }

    /// Resolves the mutually exclusive `subject` shorthand vs typed `source`.
    pub fn resolved_source(&self) -> Result<crate::trigger_source::TriggerSource, String> {
        crate::trigger_source::resolve_source(self.subject.as_deref(), self.source.as_ref())
    }

    /// Returns the NATS subject pattern when this trigger uses a NATS source.
    pub fn nats_subject(&self) -> Option<&str> {
        match (&self.subject, &self.source) {
            (Some(s), None) => Some(s.as_str()),
            (None, Some(src)) => src.nats_subject(),
            _ => None,
        }
    }
}

/// One step of a workflow graph (§11.1).
///
/// `kind` is flattened, so exactly one step type is a sibling of `id` — the
/// shape §11.2 writes (`condition` next to `then`/`else`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStep {
    /// Step id, unique among its siblings.
    pub id: String,
    /// Deadline for this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
    /// Retry policy; absent means no retry (§11.1, D14).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<StepRetry>,
    /// Compensation step run when this step fails after retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<Box<WorkflowStep>>,
    /// Which kind of step this is.
    #[serde(flatten)]
    pub kind: StepKind,
}

impl schemars::JsonSchema for WorkflowStep {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("WorkflowStep")
    }

    /// The step graph unrolled [`DECLARED_STEP_DEPTH`] levels deep: the
    /// apiserver forbids `$ref`, so the recursion cannot be expressed.
    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        step_schema(generator, DECLARED_STEP_DEPTH)
    }
}

/// How many levels of nested step lists the Workflow CRD declares in full.
///
/// A structural schema must declare every field it keeps, but cannot use
/// `$ref`, so the recursive step graph is unrolled: the top-level `steps`
/// and the step lists nested up to this many levels below them (`map.steps`,
/// `then`, `onFailure`, ...) declare every field of every step kind. Steps
/// nested deeper are kept verbatim (`x-kubernetes-preserve-unknown-fields`)
/// and validated by the controller when it parses the spec. Each level
/// multiplies the schema by the six nested-step fields: one level makes the
/// Workflow CRD about 80 KB, two make it about 570 KB, past the 256 KiB
/// `last-applied-configuration` annotation `kubectl apply` writes.
const DECLARED_STEP_DEPTH: usize = 1;

/// The schema of one step whose nested steps are declared `depth` more
/// levels deep.
fn step_schema(generator: &mut schemars::SchemaGenerator, depth: usize) -> schemars::Schema {
    let step = match depth.checked_sub(1) {
        Some(below) => step_schema(generator, below),
        None => schemars::json_schema!({
            "type": "object",
            "description": "A step nested beyond the declared depth, kept verbatim and validated by the controller.",
            "x-kubernetes-preserve-unknown-fields": true,
        }),
    };
    let steps = schemars::json_schema!({"type": "array", "items": step});
    let described = |mut schema: schemars::Schema, description: &str| {
        schema.insert("description".to_owned(), description.into());
        schema
    };
    let timeout = described(
        generator.subschema_for::<Duration>(),
        "Deadline for this step.",
    );
    let retry = described(
        generator.subschema_for::<StepRetry>(),
        "Retry policy; absent means no retry (§11.1, D14).",
    );
    let on_failure = described(
        step,
        "Compensation step run when this step fails after retries.",
    );
    let max_concurrency = described(
        generator.subschema_for::<u32>(),
        "How many elements may run at once.",
    );
    let max_iterations = described(
        generator.subschema_for::<u32>(),
        "The most iterations the loop may run.",
    );
    schemars::json_schema!({
        "type": "object",
        "description": "One step of a workflow graph (§11.1): `id`, the shared fields and exactly one step kind.",
        "required": ["id"],
        "properties": {
            "id": {"type": "string", "description": "Step id, unique among its siblings."},
            "timeout": timeout,
            "retry": retry,
            "onFailure": on_failure,
            "agent": generator.subschema_for::<AgentStep>(),
            "approval": generator.subschema_for::<ApprovalStep>(),
            "waitEvent": generator.subschema_for::<WaitEventStep>(),
            "timer": generator.subschema_for::<TimerStep>(),
            "acquireLease": generator.subschema_for::<WorkflowLeaseStep>(),
            "workflow": generator.subschema_for::<WorkflowCallStep>(),
            "call": generator.subschema_for::<CallStep>(),
            "swarm": generator.subschema_for::<SwarmStep>(),
            "parallel": {
                "type": "object",
                "description": "A `parallel` step (§11.1).",
                "required": ["branches"],
                "properties": {
                    "branches": {
                        "type": "array",
                        "description": "Branches run concurrently; each branch is an ordered step list.",
                        "items": steps,
                    },
                },
            },
            "map": {
                "type": "object",
                "description": "A `map` step (§11.1).",
                "required": ["items", "maxConcurrency", "steps"],
                "properties": {
                    "items": {"type": "string", "description": "CEL expression producing the list to iterate."},
                    "maxConcurrency": max_concurrency,
                    "steps": described(steps.clone(), "The sub-graph run for each element."),
                },
            },
            "board":{"type":"object","x-kubernetes-preserve-unknown-fields":true},
            "await":{"type":"object","x-kubernetes-preserve-unknown-fields":true},
            "machine":{"type":"object","x-kubernetes-preserve-unknown-fields":true},
            "loop": {
                "type": "object",
                "description": "A `loop` step (§11.1).",
                "required": ["while", "maxIterations", "steps"],
                "properties": {
                    "while": {"type": "string", "description": "CEL condition; the sub-graph repeats while it is true."},
                    "maxIterations": max_iterations,
                    "steps": described(steps.clone(), "The sub-graph repeated each iteration."),
                },
            },
            "condition": {"type": "string", "description": "CEL expression selecting the `then` or `else` branch."},
            "then": described(steps.clone(), "Steps run when `condition` is true."),
            "else": described(steps.clone(), "Steps run when `condition` is false."),
        },
    })
}

impl WorkflowStep {
    fn collect_cel<'a>(&'a self, path: &str, out: &mut Vec<(String, &'a str)>) {
        if let StepKind::Approval(approval) = &self.kind {
            out.push((format!("{path}.approval.title"), approval.title.as_str()));
            if let Some(description) = &approval.description {
                out.push((format!("{path}.approval.description"), description.as_str()));
            }
        }
        self.kind.collect_cel(path, out);
        if let Some(compensation) = &self.on_failure {
            compensation.collect_cel(&format!("{path}.onFailure"), out);
        }
    }

    fn collect_swarm_output_schemas<'a>(&'a self, path: &str, out: &mut Vec<(String, &'a Value)>) {
        match &self.kind {
            StepKind::Board(BoardStep {
                operation: BoardOperation::Request(r),
                ..
            }) => {
                if let Some(schema) = &r.result_schema {
                    out.push((format!("{path}.board.request.resultSchema"), schema));
                }
            }
            StepKind::Swarm(swarm) => {
                if let Some(schema) = &swarm.output_schema {
                    out.push((format!("{path}.swarm.outputSchema"), &schema.0));
                }
            }
            StepKind::Condition { then, r#else, .. } => {
                for child in then {
                    child.collect_swarm_output_schemas(&format!("{path}.then.{}", child.id), out);
                }
                for child in r#else {
                    child.collect_swarm_output_schemas(&format!("{path}.else.{}", child.id), out);
                }
            }
            StepKind::Parallel(step) => {
                for (index, branch) in step.branches.iter().enumerate() {
                    for child in branch {
                        child.collect_swarm_output_schemas(
                            &format!("{path}.parallel.branches[{index}].{}", child.id),
                            out,
                        );
                    }
                }
            }
            StepKind::Map(step) => {
                for child in &step.steps {
                    child.collect_swarm_output_schemas(&format!("{path}.map.{}", child.id), out);
                }
            }
            StepKind::Machine(m) => {
                for (name, state) in &m.states {
                    for child in &state.enter {
                        child.collect_swarm_output_schemas(
                            &format!("{path}.machine.states.{name}.enter.{}", child.id),
                            out,
                        );
                    }
                }
            }
            StepKind::Loop(step) => {
                for child in &step.steps {
                    child.collect_swarm_output_schemas(&format!("{path}.loop.{}", child.id), out);
                }
            }
            _ => {}
        }
        if let Some(compensation) = &self.on_failure {
            compensation.collect_swarm_output_schemas(&format!("{path}.onFailure"), out);
        }
    }
}

/// Retry policy for one step (§11.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StepRetry {
    /// How many times the step may be attempted, including the first.
    pub max_attempts: u32,
    /// Backoff between attempts.
    pub backoff: StepBackoff,
}

/// Exponential backoff bounds for a step retry (§11.1, W4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct StepBackoff {
    /// Delay before the first retry.
    pub initial: Duration,
    /// The longest delay between attempts.
    pub max: Duration,
}

impl StepBackoff {
    /// Exponential delay after a one-based failed attempt.
    pub fn delay_seconds(&self, attempt: u32) -> u64 {
        self.initial
            .as_secs()
            .saturating_mul(1_u64 << attempt.saturating_sub(1).min(16))
            .min(self.max.as_secs())
    }
}

/// A typed request to a swarm member.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardRequest {
    /// Member alias. Omit to leave the item open for any member to claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// Short task title.
    pub title: String,
    /// CEL request data.
    pub input: Option<String>,
    /// JSON Schema for the verdict.
    pub result_schema: Option<Value>,
    /// Maximum number of attempts.
    pub max_attempts: Option<i32>,
    /// Chain cleanup policy.
    pub on_run_close: Option<ClosePolicy>,
}
/// Cleanup of outstanding work.
#[derive(
    Clone, Copy, Debug, Default, Eq, schemars::JsonSchema, PartialEq, Serialize, Deserialize,
)]
#[serde(rename_all = "camelCase")]
pub enum ClosePolicy {
    /// Leave the request running.
    #[default]
    Abandon,
    /// Cancel with the owning chain.
    Cancel,
}
/// Board source or operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BoardStep {
    /// Swarm ID expression.
    pub swarm: String,
    /// Operation on that swarm.
    #[serde(flatten)]
    pub operation: BoardOperation,
}
/// Board operations.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BoardOperation {
    /// Start work.
    Request(BoardRequest),
    /// Non-blocking read.
    Collect(BoardSelection),
    /// Cooperative cancellation.
    Cancel(BoardSelection),
    /// Wait for selected results.
    Await(BoardSelection),
    /// Accept selected `done` items as this run (`workflow:<run>`), e.g.
    /// after an approval step: a ruling memory upkeep learns from. Refused
    /// for an item that is not done or that this run itself did.
    Accept(BoardSelection),
}
/// A single item or a snapshot of a list.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BoardSelection {
    /// CEL item ID.
    pub item: Option<String>,
    /// CEL list of IDs.
    pub items: Option<String>,
    /// any/all for waits, try/wait for cancellations.
    pub mode: Option<String>,
    /// Optional cancellation reason.
    pub reason: Option<String>,
}
/// Ordered race of persistent sources.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AwaitStep {
    /// First ready source wins.
    pub any: Vec<AwaitSource>,
}
/// One wait candidate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AwaitSource {
    /// Oldest, latest or all matching signals.
    Signal(SignalSource),
    /// One approval or a group of approvals.
    Approval(ApprovalSource),
    /// Child results.
    Workflow(WorkflowTarget),
    /// Relative duration, including zero.
    After(String),
    /// CEL timestamp.
    Until(String),
    /// Board selection.
    Board {
        /// CEL swarm ID.
        swarm: String,
        /// Selected items.
        #[serde(flatten)]
        selection: BoardSelection,
    },
}

/// Approval ID shorthand or explicit selection for an await source.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ApprovalSource {
    /// CEL approval ID.
    Id(String),
    /// Single or multiple approval IDs.
    Selection(ApprovalSelection),
}

/// Snapshot one approval or a list of approvals at wait registration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApprovalSelection {
    /// CEL expression for one ID.
    pub id: Option<String>,
    /// CEL expression for IDs or open approval handles.
    pub ids: Option<String>,
    /// Wait for any or all (default) of the selected approvals.
    pub mode: Option<String>,
}

/// Signal selector shorthand or detailed options.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SignalSource {
    /// Oldest by name.
    Name(String),
    /// Explicit selector.
    Options(SignalOptions),
}
/// How to consume matching signals.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SignalOptions {
    /// Inbox name.
    pub name: String,
    /// one, all, latest.
    pub mode: Option<String>,
    /// CEL predicate.
    pub filter: Option<String>,
    /// CEL ordering key.
    pub order_by: Option<String>,
    /// Inclusive retirement cutoff.
    pub supersede_through: Option<String>,
}

impl BoardSelection {
    fn validate(&self, cancel: bool) -> Result<(), String> {
        if self.item.is_some() == self.items.is_some() {
            return Err("expected item or items".into());
        }
        if let Some(mode) = self.mode.as_deref()
            && !(if cancel {
                ["try", "wait"]
            } else {
                ["any", "all"]
            })
            .contains(&mode)
        {
            return Err(format!("invalid board mode {mode}"));
        }
        Ok(())
    }
    fn cel<'a>(&'a self, path: &str, out: &mut Vec<(String, &'a str)>) {
        if let Some(v) = self.item.as_ref().or(self.items.as_ref()) {
            out.push((format!("{path}.items"), v));
        }
    }
}

/// Explicit handoff to a fresh run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Continuation {
    /// CEL input for the successor.
    pub input: String,
    /// Definition policy, latest by default.
    #[serde(default)]
    pub version: ContinuationVersion,
}
/// Revision selection on rollover.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContinuationVersion {
    /// Prefer the active revision, falling back to the current pin.
    #[default]
    Latest,
    /// Keep the current pinned revision.
    Pin,
}

/// A state graph with a bounded number of transitions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineStep {
    /// Snapshot values over workflow input and visit data.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub derived: BTreeMap<String, String>,
    /// State name or CEL selector.
    pub initial: String,
    #[serde(default)]
    /// CEL input for the first visit.
    pub input: Option<String>,
    /// Transition budget for this instance.
    pub max_transitions: u32,
    #[serde(default)]
    /// Terminal diversion state.
    pub on_limit: Option<String>,
    /// States keyed by name.
    pub states: BTreeMap<String, MachineState>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// One machine state.
pub struct MachineState {
    /// Ordered recovery edges for unhandled failures in this visit's enter graph.
    #[serde(rename = "onFailure", default, skip_serializing_if = "Vec::is_empty")]
    pub on_failure: Vec<MachineTransition>,
    /// Hand off at this checkpoint. Only root machines may continue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#continue: Option<Continuation>,
    #[serde(default)]
    /// Steps repeated on each visit.
    pub enter: Vec<WorkflowStep>,
    #[serde(default)]
    /// Ordered outgoing edges.
    pub transitions: Vec<MachineTransition>,
    #[serde(default)]
    /// CEL output of a terminal state.
    pub r#return: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// One machine transition.
pub struct MachineTransition {
    /// Immutable locals for this edge.
    #[serde(default, rename = "let", skip_serializing_if = "Vec::is_empty")]
    pub bindings: Vec<crate::machine::Binding>,
    /// Target state.
    pub to: String,
    #[serde(default)]
    /// Optional CEL guard.
    pub when: Option<String>,
    #[serde(default)]
    /// CEL input for the next visit.
    pub with: Option<String>,
}

/// Lifetime of a workflow-owned exclusive project lease.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum WorkflowLeaseRelease {
    /// Release when the current run ends, including continuation.
    #[default]
    Run,
    /// Keep the grant and fencing token until the last run ends.
    Chain,
}

impl WorkflowLeaseRelease {
    /// Stable database spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Chain => "chain",
        }
    }
}

/// Acquire an exclusive resource in the pinned workflow's own project.
/// The step path is its local name. Busy resources use the step retry policy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowLeaseStep {
    /// Release at run end (default) or transfer through continuation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_on: Option<WorkflowLeaseRelease>,
    /// Literal project key or =CEL expression returning a string. The resolved
    /// key must be trimmed, 1–256 bytes, without control characters or empty,
    /// dot or double-dot slash-separated segments.
    pub resource: String,
}

impl WorkflowLeaseStep {
    /// Only the declaration can introduce an expression. Its result is data.
    pub fn resource_expr(&self) -> Option<&str> {
        self.resource.strip_prefix('=')
    }

    /// Check both declared literal keys and evaluated keys before acquisition.
    pub fn validate_resource(resource: &str) -> Result<(), &'static str> {
        if resource.is_empty()
            || resource.len() > 256
            || resource.trim() != resource
            || resource.chars().any(char::is_control)
            || resource
                .split('/')
                .any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(
                "must be a trimmed project key of 1–256 bytes without control characters or empty, . or .. segments",
            );
        }
        Ok(())
    }
}

/// The body of a step: exactly one variant (§11.1).
///
/// `condition` is a CEL string sitting next to `then` and `else`, matching the
/// §11.2 document rather than nesting those branches under the condition.
/// Schema: see `step_schema` (the apiserver forbids recursive `$ref`, so
/// the variants are spelled out there).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StepKind {
    /// Create a task of an agent's operation.
    Agent(AgentStep),
    /// Create an approval and wait for it to be resolved.
    Approval(ApprovalStep),
    /// Wait for a CloudEvent on a subject.
    WaitEvent(WaitEventStep),
    /// Wait for a duration or until a timestamp.
    Timer(TimerStep),
    /// Acquire an exclusive project lease until this run closes.
    AcquireLease(WorkflowLeaseStep),
    /// Run branches concurrently.
    Parallel(ParallelStep),
    /// Run a sub-graph for each element of a CEL list.
    Map(MapStep),
    /// Repeat a sub-graph while a CEL condition holds.
    Loop(LoopStep),
    /// Run a bounded state graph.
    Machine(MachineStep),
    /// Operate on a shared swarm board.
    Board(BoardStep),
    /// Wait for the first ready source.
    Await(AwaitStep),
    /// Start another workflow and wait for it.
    Workflow(WorkflowCallStep),
    /// Execute a deterministic 0-LLM HTTP or MCP call using a workflow grant.
    Call(CallStep),
    /// Spin up (or reuse a keyed) runtime `Swarm`, post a kickoff message, wait
    /// until quiescence or close, and collect `to: ["owner"]` replies + items
    /// (SPEC-0005 Stage 3).
    Swarm(SwarmStep),
    /// Evaluate CEL and take the `then` or `else` branch.
    ///
    /// Untagged and last: §11.2 writes `condition`, `then` and `else` as
    /// siblings of `id`, which an internally tagged variant cannot express.
    /// The other variants claim their key first, so this only matches a step
    /// that carries `condition`.
    #[serde(untagged)]
    Condition {
        /// CEL expression selecting the branch.
        condition: String,
        /// Steps run when `condition` is true.
        #[serde(default)]
        then: Vec<WorkflowStep>,
        /// Steps run when `condition` is false.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        r#else: Vec<WorkflowStep>,
    },
}

impl StepKind {
    fn collect_cel<'a>(&'a self, path: &str, out: &mut Vec<(String, &'a str)>) {
        match self {
            Self::Agent(step) => {
                out.push((format!("{path}.agent.input"), step.input.as_str()));
                if let Some(endpoint) = &step.endpoint {
                    out.push((format!("{path}.agent.endpoint"), endpoint.as_str()));
                }
                if let Some(model) = &step.model {
                    out.push((format!("{path}.agent.model"), model.as_str()));
                }
                if let Some(effort) = &step.reasoning_effort {
                    out.push((format!("{path}.agent.reasoningEffort"), effort.as_str()));
                }
                if let Some(fairness_key) = &step.fairness_key {
                    out.push((format!("{path}.agent.fairnessKey"), fairness_key.as_str()));
                }
                if let Some(session) = &step.session {
                    out.push((format!("{path}.agent.session.key"), session.key.as_str()));
                }
            }
            Self::Approval(_) => {}
            Self::AcquireLease(step) => {
                if let Some(expr) = step.resource_expr() {
                    out.push((format!("{path}.acquireLease.resource"), expr));
                }
            }
            Self::WaitEvent(step) => {
                if let Some(filter) = &step.filter {
                    out.push((format!("{path}.waitEvent.filter"), filter.as_str()));
                }
                if let Some(crate::trigger_source::TriggerSource::ObservedRead(obs)) = &step.source
                {
                    out.push((
                        format!("{path}.waitEvent.source.identity"),
                        obs.identity.as_str(),
                    ));
                    if let Some(project) = &obs.project {
                        out.push((format!("{path}.waitEvent.source.project"), project.as_str()));
                    }
                }
            }
            Self::Timer(step) => {
                if let Some(until) = &step.until {
                    out.push((format!("{path}.timer.until"), until.as_str()));
                }
            }
            Self::Condition {
                condition,
                then,
                r#else,
            } => {
                out.push((format!("{path}.condition"), condition.as_str()));
                collect_steps(&format!("{path}.then"), then, out);
                collect_steps(&format!("{path}.else"), r#else, out);
            }
            Self::Parallel(step) => {
                for (index, branch) in step.branches.iter().enumerate() {
                    collect_steps(&format!("{path}.parallel.branches[{index}]"), branch, out);
                }
            }
            Self::Map(step) => {
                out.push((format!("{path}.map.items"), step.items.as_str()));
                collect_steps(&format!("{path}.map.steps"), &step.steps, out);
            }
            Self::Board(b) => {
                out.push((format!("{path}.board.swarm"), &b.swarm));
                match &b.operation {
                    BoardOperation::Request(r) => {
                        if let Some(v) = &r.input {
                            out.push((format!("{path}.board.request.input"), v));
                        }
                    }
                    BoardOperation::Cancel(s)
                    | BoardOperation::Collect(s)
                    | BoardOperation::Await(s)
                    | BoardOperation::Accept(s) => s.cel(path, out),
                }
            }
            Self::Await(a) => {
                for src in &a.any {
                    match src {
                        AwaitSource::After(_) | AwaitSource::Signal(SignalSource::Name(_)) => {}
                        AwaitSource::Approval(ApprovalSource::Id(v)) => {
                            out.push((format!("{path}.await.approval"), v))
                        }
                        AwaitSource::Approval(ApprovalSource::Selection(s)) => {
                            if let Some(v) = &s.id {
                                out.push((format!("{path}.await.approval.id"), v));
                            }
                            if let Some(v) = &s.ids {
                                out.push((format!("{path}.await.approval.ids"), v));
                            }
                        }
                        AwaitSource::Until(v) => out.push((path.to_string(), v)),
                        AwaitSource::Signal(SignalSource::Options(o)) => {
                            for e in [&o.filter, &o.order_by, &o.supersede_through]
                                .into_iter()
                                .flatten()
                            {
                                out.push((path.to_string(), e));
                            }
                        }
                        AwaitSource::Workflow(t) => {
                            for e in [&t.run, &t.runs].into_iter().flatten() {
                                out.push((path.to_string(), e));
                            }
                        }
                        AwaitSource::Board { swarm, selection } => {
                            out.push((format!("{path}.await.board.swarm"), swarm));
                            selection.cel(path, out);
                        }
                    }
                }
            }
            Self::Machine(m) => {
                for (name, expr) in &m.derived {
                    out.push((format!("{path}.machine.derived.{name}"), expr));
                }
                if !m.states.contains_key(&m.initial) {
                    out.push((format!("{path}.machine.initial"), &m.initial));
                }
                if let Some(v) = &m.input {
                    out.push((format!("{path}.machine.input"), v));
                }
                for (name, state) in &m.states {
                    let p = format!("{path}.machine.states.{name}");
                    collect_steps(&format!("{p}.enter"), &state.enter, out);
                    if let Some(c) = &state.r#continue {
                        out.push((format!("{p}.continue.input"), &c.input));
                    }
                    if let Some(v) = &state.r#return {
                        out.push((format!("{p}.return"), v));
                    }
                    for (field, edges) in [
                        ("transitions", &state.transitions),
                        ("onFailure", &state.on_failure),
                    ] {
                        for (i, t) in edges.iter().enumerate() {
                            for b in &t.bindings {
                                out.push((format!("{p}.{field}[{i}].let.{}", b.name), &b.value));
                            }
                            if let Some(v) = &t.when {
                                out.push((format!("{p}.{field}[{i}].when"), v));
                            }
                            if let Some(v) = &t.with {
                                out.push((format!("{p}.{field}[{i}].with"), v));
                            }
                        }
                    }
                }
            }
            Self::Loop(step) => {
                out.push((format!("{path}.loop.while"), step.r#while.as_str()));
                collect_steps(&format!("{path}.loop.steps"), &step.steps, out);
            }
            Self::Workflow(step) => {
                for t in [&step.signal, &step.cancel].into_iter().flatten() {
                    for e in [&t.run, &t.runs, &t.key, &t.input].into_iter().flatten() {
                        out.push((path.to_string(), e));
                    }
                }
                if let Some(input) = &step.input {
                    out.push((format!("{path}.workflow.input"), input.as_str()));
                }
            }
            Self::Call(step) => {
                if let Some(path_expr) = &step.path {
                    out.push((format!("{path}.call.path"), path_expr.as_str()));
                }
                for (name, expr) in &step.headers {
                    out.push((format!("{path}.call.headers.{name}"), expr.as_str()));
                }
                if let Some(body) = &step.body {
                    out.push((format!("{path}.call.body"), body.as_str()));
                }
                if let Some(arguments) = &step.arguments {
                    out.push((format!("{path}.call.arguments"), arguments.as_str()));
                }
            }
            Self::Swarm(step) => {
                if let Some(key) = &step.key {
                    out.push((format!("{path}.swarm.key"), key.as_str()));
                }
                if !step.prompt.is_empty() {
                    out.push((format!("{path}.swarm.prompt"), step.prompt.as_str()));
                }
                if let Some(expr) = &step.bootstrap {
                    out.push((format!("{path}.swarm.bootstrap"), expr.as_str()));
                }
                for (index, member) in step.members.iter().enumerate() {
                    if let Some(endpoint) = &member.endpoint {
                        out.push((
                            format!("{path}.swarm.members[{index}].endpoint"),
                            endpoint.as_str(),
                        ));
                    }
                }
            }
        }
    }
}

fn collect_steps<'a>(path: &str, steps: &'a [WorkflowStep], out: &mut Vec<(String, &'a str)>) {
    for step in steps {
        step.collect_cel(&format!("{path}.{}", step.id), out);
    }
}

/// Checks sibling step ids and recurses into every nested graph.
fn validate_siblings(
    path: &str,
    steps: &[WorkflowStep],
    grants: &BTreeMap<&str, &GrantSpec>,
) -> Result<(), String> {
    let mut seen = BTreeMap::new();
    for step in steps {
        if step.id.is_empty() {
            return Err(format!("{path} contains a step with an empty id"));
        }
        if seen.insert(step.id.clone(), ()).is_some() {
            return Err(format!("step id {:?} is duplicated under {path}", step.id));
        }
        let step_path = format!("{path}.{}", step.id);
        validate_kind(&step_path, &step.kind, grants)?;
        if let Some(compensation) = &step.on_failure {
            validate_siblings(
                &format!("{step_path}.onFailure"),
                std::slice::from_ref(compensation),
                grants,
            )?;
        }
    }
    Ok(())
}

fn validate_kind(
    path: &str,
    kind: &StepKind,
    grants: &BTreeMap<&str, &GrantSpec>,
) -> Result<(), String> {
    match kind {
        StepKind::AcquireLease(step) => match step.resource_expr() {
            Some(expr) if expr.trim().is_empty() => Err(format!(
                "{path}.acquireLease.resource requires an expression after ="
            )),
            Some(_) => Ok(()), // Compiled with the other workflow CEL expressions.
            None => WorkflowLeaseStep::validate_resource(&step.resource)
                .map_err(|e| format!("{path}.acquireLease.resource {e}")),
        },
        StepKind::Map(step) => {
            if step.max_concurrency == 0 {
                return Err(format!("{path}.map.maxConcurrency must be at least 1"));
            }
            if step.steps.is_empty() {
                return Err(format!("{path}.map has no steps"));
            }
            validate_siblings(&format!("{path}.map.steps"), &step.steps, grants)
        }
        StepKind::Workflow(call) => {
            if usize::from(!call.workflow.is_empty())
                + usize::from(call.signal.is_some())
                + usize::from(call.cancel.is_some())
                != 1
            {
                return Err(format!(
                    "{path}: expected a child workflow, signal or cancel"
                ));
            }
            if let Some(t) = call.signal.as_ref().or(call.cancel.as_ref())
                && (t.key.is_some() != t.workflow.is_some()
                    || usize::from(t.key.is_some())
                        + usize::from(t.run.is_some())
                        + usize::from(t.runs.is_some())
                        != 1
                    || (call.signal.is_some()
                        && (t.runs.is_some() || t.name.as_deref().is_none_or(str::is_empty))))
            {
                return Err(format!("{path}: invalid workflow target"));
            }
            Ok(())
        }
        StepKind::Board(b) => match &b.operation {
            BoardOperation::Request(r)
                if r.title.is_empty()
                    || r.assignee
                        .as_deref()
                        .is_some_and(|alias| alias.trim().is_empty())
                    || r.max_attempts.unwrap_or(1) < 1 =>
            {
                Err(format!("{path}: invalid board request"))
            }
            BoardOperation::Request(_) => Ok(()),
            BoardOperation::Cancel(s) => s.validate(true),
            BoardOperation::Collect(s) | BoardOperation::Await(s) => s.validate(false),
            BoardOperation::Accept(s) if s.mode.is_some() || s.reason.is_some() => {
                Err(format!("{path}: board accept takes item or items only"))
            }
            BoardOperation::Accept(s) => s.validate(false),
        },
        StepKind::Await(a) => {
            if a.any.is_empty() {
                return Err(format!("{path}.await.any must not be empty"));
            }
            for src in &a.any {
                match src {
                    AwaitSource::Signal(SignalSource::Options(o)) => {
                        if !matches!(o.mode.as_deref(), None | Some("one" | "all" | "latest"))
                            || (o.order_by.is_some() && o.mode.as_deref() != Some("latest"))
                            || (o.supersede_through.is_some() && o.order_by.is_none())
                        {
                            return Err(format!("{path}: invalid signal selector"));
                        }
                    }
                    AwaitSource::Approval(ApprovalSource::Selection(s))
                        if s.id.is_some() == s.ids.is_some()
                            || !matches!(s.mode.as_deref(), None | Some("all" | "any")) =>
                    {
                        return Err(format!("{path}: invalid approval wait"));
                    }
                    AwaitSource::Workflow(t)
                        if t.run.is_some() == t.runs.is_some()
                            || !matches!(t.mode.as_deref(), None | Some("all" | "any")) =>
                    {
                        return Err(format!("{path}: invalid workflow wait"));
                    }
                    AwaitSource::Board { selection, .. } => selection.validate(false)?,
                    _ => {}
                }
            }
            Ok(())
        }
        StepKind::Machine(m) => {
            if m.max_transitions == 0 || m.states.is_empty() || m.initial.is_empty() {
                return Err(format!(
                    "{path}.machine requires initial, states and positive maxTransitions"
                ));
            }
            if let Some(limit) = &m.on_limit
                && !m.states.get(limit).is_some_and(|s| {
                    (s.r#return.is_some() || s.r#continue.is_some())
                        && s.transitions.is_empty()
                        && s.on_failure.is_empty()
                })
            {
                return Err(format!(
                    "{path}.machine.onLimit must name a terminal state without onFailure"
                ));
            }
            for (name, state) in &m.states {
                if name.is_empty()
                    || name.contains(['.', '[', ']'])
                    || usize::from(state.r#return.is_some())
                        + usize::from(state.r#continue.is_some())
                        + usize::from(!state.transitions.is_empty())
                        != 1
                    || (state.r#continue.is_some() && path.matches('.').count() != 1)
                {
                    return Err(format!(
                        "{path}: invalid machine state {name}, expected return, root continue or transitions"
                    ));
                }
                for (field, edges) in [
                    ("transitions", &state.transitions),
                    ("onFailure", &state.on_failure),
                ] {
                    for (i, t) in edges.iter().enumerate() {
                        if !m.states.contains_key(&t.to)
                            || (t.when.is_none() && i + 1 != edges.len())
                        {
                            return Err(format!(
                                "{path}: invalid transition {name}.{field}[{i}] to {}",
                                t.to
                            ));
                        }
                    }
                }
                validate_siblings(
                    &format!("{path}.machine.states.{name}.enter"),
                    &state.enter,
                    grants,
                )?;
            }
            Ok(())
        }
        StepKind::Loop(step) => {
            if step.max_iterations == 0 {
                return Err(format!("{path}.loop.maxIterations must be at least 1"));
            }
            if step.steps.is_empty() {
                return Err(format!("{path}.loop has no steps"));
            }
            validate_siblings(&format!("{path}.loop.steps"), &step.steps, grants)
        }
        StepKind::Condition { then, r#else, .. } => {
            validate_siblings(&format!("{path}.then"), then, grants)?;
            validate_siblings(&format!("{path}.else"), r#else, grants)
        }
        StepKind::Parallel(step) => {
            if step.branches.is_empty() {
                return Err(format!("{path}.parallel has no branches"));
            }
            for (index, branch) in step.branches.iter().enumerate() {
                if branch.is_empty() {
                    return Err(format!("{path}.parallel.branches[{index}] is empty"));
                }
                validate_siblings(
                    &format!("{path}.parallel.branches[{index}]"),
                    branch,
                    grants,
                )?;
            }
            Ok(())
        }
        StepKind::Call(step) => {
            let Some(grant) = grants.get(step.grant.as_str()) else {
                return Err(format!(
                    "{path}.call references unknown grant {:?}",
                    step.grant
                ));
            };
            if grant.http.is_some() {
                if step.tool.is_some() || step.arguments.is_some() {
                    return Err(format!(
                        "{path}.call uses http grant {:?} and cannot set `tool` or `arguments`",
                        step.grant
                    ));
                }
                if let Some(method) = &step.method {
                    let trimmed = method.trim();
                    if trimmed.is_empty()
                        || !trimmed
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                    {
                        return Err(format!(
                            "{path}.call.method {method:?} is not a valid HTTP method"
                        ));
                    }
                }
            } else if let Some(mcp) = &grant.mcp {
                let tool = step
                    .tool
                    .as_deref()
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                    .ok_or_else(|| {
                        format!(
                            "{path}.call uses mcp grant {:?} and requires a non-empty `tool`",
                            step.grant
                        )
                    })?;
                if step.method.is_some() || step.path.is_some() || step.body.is_some() {
                    return Err(format!(
                        "{path}.call uses mcp grant {:?} and cannot set `method`, `path`, or `body`",
                        step.grant
                    ));
                }
                if let Some(entries) = &mcp.tools {
                    let matching: Vec<_> = entries
                        .iter()
                        .filter(|entry| crate::tool_policy::glob_matches(entry.name(), tool))
                        .collect();
                    if matching.is_empty()
                        || matching.iter().any(|entry| {
                            entry.entry().policy == crate::tool_policy::ToolPolicy::Deny
                        })
                    {
                        return Err(format!(
                            "{path}.call tool {tool:?} is not allowed by mcp grant {:?}",
                            step.grant
                        ));
                    }
                }
            }
            Ok(())
        }
        StepKind::Swarm(step) => validate_swarm_step(path, step),
        StepKind::Agent(step) => {
            if let Some(priority) = step.priority
                && !(1..=5).contains(&priority)
            {
                return Err(format!(
                    "{path}.agent.priority must be between 1 and 5, got {priority}"
                ));
            }
            if step.session.is_some() && (step.priority.is_some() || step.fairness_key.is_some()) {
                return Err(format!(
                    "{path}.agent cannot set priority or fairnessKey with session"
                ));
            }
            Ok(())
        }
        StepKind::Approval(_) | StepKind::Timer(_) => Ok(()),
        StepKind::WaitEvent(wait) => {
            let source = wait
                .resolved_source()
                .map_err(|err| format!("{path}.waitEvent: {err}"))?;
            let issues = crate::trigger_source::validate_source_syntax(&source);
            if let Some(first) = issues.into_iter().next() {
                return Err(format!("{path}.waitEvent: {first}"));
            }
            Ok(())
        }
    }
}

/// An `agent` step: one task of an operation (§11.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentStep {
    /// Agent to run.
    pub agent: String,
    /// Operation of that agent.
    pub operation: String,
    /// CEL expression building the task input.
    pub input: String,
    /// CEL expression naming the endpoint the task resolves; absent means `stable` (§14.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// CEL expression naming a bounded per-task model override (must be in the
    /// target revision's model grants).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// CEL expression naming a bounded per-task reasoning effort override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Turn priority in a lease group (1 goes first, 5 last). Absent inherits
    /// from the workflow run or uses the group default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 5))]
    pub priority: Option<i16>,
    /// CEL expression returning the turn fairness key in a lease group. Absent
    /// falls back to the workflow run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fairness_key: Option<String>,
    /// The memory stores its task holds, beside the ones the agent's spec
    /// lists (SPEC-0004). Nobody creates such a task with a request, so the
    /// step names them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryMount>,
    /// Send this step as a turn on a keyed session instead of a one-shot task (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionTargetSpec>,
}

/// A `approval` step (§11.1, §11.4).
///
/// `title` and `description` are CEL expressions evaluated when the approval is
/// created; `form` is a JSON Schema (inline or a `configmap://` reference).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ApprovalStep {
    /// Default true. False returns an approval handle immediately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<bool>,
    /// CEL expression producing the approval title.
    pub title: String,
    /// CEL expression producing the approval description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Users or groups allowed to resolve the approval.
    pub assignees: Vec<String>,
    /// JSON Schema form the resolution values validate against.
    pub form: FreeformJson,
    /// Decisions the resolver may choose.
    pub decisions: Vec<String>,
}

/// A `waitEvent` step (§11.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WaitEventStep {
    /// NATS subject shorthand (mutually exclusive with `source`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Typed event or observed-read source (mutually exclusive with `subject`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<crate::trigger_source::TriggerSource>,
    /// CEL filter the event must match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

impl WaitEventStep {
    /// Resolves the mutually exclusive `subject` shorthand vs typed `source`.
    pub fn resolved_source(&self) -> Result<crate::trigger_source::TriggerSource, String> {
        crate::trigger_source::resolve_source(self.subject.as_deref(), self.source.as_ref())
    }

    /// Returns the NATS subject pattern when this step uses a NATS source.
    pub fn nats_subject(&self) -> Option<&str> {
        match (&self.subject, &self.source) {
            (Some(s), None) => Some(s.as_str()),
            (None, Some(src)) => src.nats_subject(),
            _ => None,
        }
    }
}

/// A `timer` step: wait for a duration or until a CEL timestamp (§11.1).
///
/// Exactly one of `duration` and `until` is set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TimerStep {
    /// How long to wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<Duration>,
    /// CEL expression producing the timestamp to wait until.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<String>,
}

/// A `parallel` step (§11.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParallelStep {
    /// Branches run concurrently; each branch is an ordered step list.
    pub branches: Vec<Vec<WorkflowStep>>,
}

/// A `map` step (§11.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MapStep {
    /// CEL expression producing the list to iterate.
    pub items: String,
    /// How many elements may run at once.
    pub max_concurrency: u32,
    /// The sub-graph run for each element.
    pub steps: Vec<WorkflowStep>,
}

/// A `loop` step (§11.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoopStep {
    /// CEL condition; the sub-graph repeats while it is true.
    pub r#while: String,
    /// The most iterations the loop may run.
    pub max_iterations: u32,
    /// The sub-graph repeated each iteration.
    pub steps: Vec<WorkflowStep>,
}

/// A `workflow` step: start another workflow and wait (§11.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCallStep {
    /// Default true. False returns the child handle immediately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<bool>,
    /// Cleanup policy for a nonblocking child.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_parent_close: Option<ClosePolicy>,
    /// Send to a run or key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<WorkflowTarget>,
    /// Cancel one or more runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<WorkflowTarget>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    /// Name of the workflow to start.
    pub workflow: String,
    /// CEL expression building that workflow's input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
}

/// Workflow handle or keyed address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WorkflowTarget {
    /// CEL run ID.
    pub run: Option<String>,
    /// CEL list of run IDs.
    pub runs: Option<String>,
    /// Target workflow name.
    pub workflow: Option<String>,
    /// CEL trigger key.
    pub key: Option<String>,
    /// Signal name.
    pub name: Option<String>,
    /// CEL signal payload.
    pub input: Option<String>,
    /// any or all for waits.
    pub mode: Option<String>,
}

/// A deterministic 0-LLM `call` step executing an HTTP or MCP request directly
/// through a grant declared on `WorkflowSpec.grants`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CallStep {
    /// Name of the grant in `WorkflowSpec.grants` to use.
    pub grant: String,
    /// HTTP method for an `http` grant (default `"GET"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// CEL expression evaluating to a path relative to `http.baseUrl`,
    /// checked against `http.pathPrefixes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Optional request headers whose values are CEL expressions.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// CEL expression evaluating to the HTTP request body (JSON or string).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// MCP tool name for an `mcp` grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// CEL expression evaluating to a JSON object of arguments for an `mcp` grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<String>,
    /// Per-call timeout (default `30s`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
}

/// One initial member of a workflow `swarm` step (SPEC-0005 Stage 3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmStepMember {
    /// Agent in the workflow's project.
    pub agent: String,
    /// Session turn operation of that agent.
    pub operation: String,
    /// Unique member alias inside the swarm; defaults to `agent` name.
    /// `"owner"` is reserved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    /// CEL expression naming the endpoint the member resolves; absent means `stable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Idle TTL for the member session, e.g. `10m`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl: Option<Duration>,
    /// Optional per-turn spend cap override in USD for this member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_budget_usd: Option<f64>,
    /// Whether to start hot immediately (default `false`: cold-born).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub warm: bool,
    /// Auto-post target alias for external members (defaults to `"owner"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    /// Spec-declared memory stores mounted on this member session (SPEC-0004).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryMount>,
}

/// A bounded `swarm` step: spin up (or reuse a keyed) runtime `Swarm`, post a
/// kickoff message, wait until the swarm reaches quiescence or closes, and
/// collect its `to: ["owner"]` messages, work items, and spend summary
/// (SPEC-0005 Stage 3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmStep {
    /// Wait for quiescence (default). False creates a workflow-owned swarm
    /// atomically and immediately returns its swarmId.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<bool>,
    /// Owned swarm lifetime when the workflow chain ends (default cancel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_parent_close: Option<ClosePolicy>,
    /// CEL object for wait: false. Accepts the native SwarmBootstrap fields
    /// (roles, governance, sandbox, workflowMembers, machine, stores, etc.),
    /// optional metadata and additional literal members.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap: Option<String>,
    /// Optional CEL expression producing a stable swarm lookup key
    /// (SPEC-0005 Stage 2). When set, an active swarm with that key is reused
    /// instead of creating a new one, and `closeOnComplete` defaults to `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Policy when `key` has no active or historical swarm (`create` default, or
    /// `drop` to skip cleanly without spawning a new swarm). Requires `key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_missing: Option<crate::session::SessionMissingPolicy>,
    /// Policy when `key` matches a previously closed swarm (`recreate` default,
    /// `drop`, or `reject`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_closed: Option<crate::session::SessionClosedPolicy>,
    /// Policy when `key` matches an active swarm that is currently busy
    /// (`queue` default, `inject`, or `drop`). Requires `key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_busy: Option<crate::session::SwarmBusyPolicy>,
    /// Swarm lifetime; defaults to `4h` (capped at `30d`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<Duration>,
    /// Optional hard total spend cap in USD across all turns in the swarm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_turn_budget_usd: Option<f64>,
    /// Maximum causal hops for agent-originated wakes (default 6, max 32).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hops: Option<u32>,
    /// Maximum active members permitted (default 32, max 128).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_members: Option<u32>,
    /// Optional runtime-agnostic cap on concurrently hot member sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_sessions: Option<u32>,
    /// Optional human/group approvers assigned to rolled-up member tool approvals.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approvers: Vec<String>,
    /// Initial member roster (created cold unless `warm: true`). May be empty
    /// only when `key` is set together with `onMissing: drop`.
    #[serde(default)]
    pub members: Vec<SwarmStepMember>,
    /// Kickoff recipients. Omit both to and prompt for creation alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub to: Vec<String>,
    /// CEL expression evaluating to the kickoff message body (string, or JSON
    /// serialized to text).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    /// Whether to close the swarm once it reaches quiescence. Defaults to `true`
    /// for ephemeral swarms (`key` absent) and `false` for keyed swarms (`key`
    /// present) so keyed swarms remain open for follow-up triggers/steps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_on_complete: Option<bool>,
    /// Optional JSON Schema enforcing messages posted `to: ["owner"]`.
    /// When set, `swarm_post(to=["owner"])` validates the JSON body in-turn so
    /// the swarm can self-repair, and the settled step output exposes the
    /// parsed value under `result`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<FreeformJson>,
}

fn validate_swarm_step(path: &str, step: &SwarmStep) -> Result<(), String> {
    let owned = step.wait == Some(false);
    if owned {
        if step.on_busy.is_some()
            || step.on_missing.is_some()
            || step.close_on_complete.is_some()
            || step.output_schema.is_some()
            || step.on_closed == Some(crate::session::SessionClosedPolicy::Drop)
        {
            return Err(format!(
                "{path}.swarm: wait: false cannot reuse, drop or wait for a swarm result"
            ));
        }
        if step.to.is_empty() != step.prompt.is_empty() {
            return Err(format!(
                "{path}.swarm: provide both to and prompt or neither"
            ));
        }
    } else if step.bootstrap.is_some() || step.on_parent_close.is_some() {
        return Err(format!(
            "{path}.swarm: bootstrap and onParentClose require wait: false"
        ));
    }
    let drop_if_missing = step.on_missing == Some(crate::session::SessionMissingPolicy::Drop);
    if drop_if_missing && step.key.is_none() {
        return Err(format!(
            "{path}.swarm.onMissing: drop requires `key` to be set"
        ));
    }
    if step.on_busy.is_some() && step.key.is_none() {
        return Err(format!("{path}.swarm.onBusy requires `key` to be set"));
    }
    if let Some(schema) = &step.output_schema
        && !schema.0.is_object()
    {
        return Err(format!(
            "{path}.swarm.outputSchema must be a JSON Schema object"
        ));
    }
    if !owned && step.members.is_empty() && !(step.key.is_some() && drop_if_missing) {
        return Err(format!("{path}.swarm.members must not be empty"));
    }
    if !owned && step.to.is_empty() {
        return Err(format!("{path}.swarm.to must not be empty"));
    }
    if (!owned || !step.prompt.is_empty()) && step.prompt.trim().is_empty() {
        return Err(format!("{path}.swarm.prompt must not be empty"));
    }
    if let Some(usd) = step.budget_usd
        && (!usd.is_finite() || usd <= 0.0)
    {
        return Err(format!(
            "{path}.swarm.budgetUsd must be a positive finite number"
        ));
    }
    if let Some(usd) = step.member_turn_budget_usd
        && (!usd.is_finite() || usd <= 0.0)
    {
        return Err(format!(
            "{path}.swarm.memberTurnBudgetUsd must be a positive finite number"
        ));
    }
    if let Some(hops) = step.max_hops
        && (hops == 0 || hops > 32)
    {
        return Err(format!("{path}.swarm.maxHops must be between 1 and 32"));
    }
    if let Some(max_members) = step.max_members {
        if max_members == 0 || max_members > 128 {
            return Err(format!("{path}.swarm.maxMembers must be between 1 and 128"));
        }
        if step.members.len() > max_members as usize {
            return Err(format!(
                "{path}.swarm.members count ({}) exceeds maxMembers ({max_members})",
                step.members.len()
            ));
        }
    }
    if let Some(cap) = step.max_concurrent_sessions
        && cap == 0
    {
        return Err(format!(
            "{path}.swarm.maxConcurrentSessions must be at least 1"
        ));
    }
    let mut aliases = BTreeMap::new();
    for (index, member) in step.members.iter().enumerate() {
        if member.agent.trim().is_empty() {
            return Err(format!(
                "{path}.swarm.members[{index}].agent must not be empty"
            ));
        }
        if member.operation.trim().is_empty() {
            return Err(format!(
                "{path}.swarm.members[{index}].operation must not be empty"
            ));
        }
        let alias = member.alias.as_deref().unwrap_or(&member.agent);
        crate::swarm::validate_swarm_alias(alias)
            .map_err(|err| format!("{path}.swarm.members[{index}].alias: {err}"))?;
        if aliases.insert(alias.to_owned(), ()).is_some() {
            return Err(format!(
                "{path}.swarm.members has duplicate alias {alias:?}"
            ));
        }
        if let Some(usd) = member.turn_budget_usd
            && (!usd.is_finite() || usd <= 0.0)
        {
            return Err(format!(
                "{path}.swarm.members[{index}].turnBudgetUsd must be a positive finite number"
            ));
        }
        if let Some(reply_to) = &member.reply_to
            && reply_to != crate::swarm::OWNER_ALIAS
        {
            crate::swarm::validate_swarm_alias(reply_to)
                .map_err(|err| format!("{path}.swarm.members[{index}].replyTo: {err}"))?;
        }
    }
    for recipient in &step.to {
        if recipient == crate::swarm::OWNER_ALIAS {
            continue;
        }
        crate::swarm::validate_swarm_alias(recipient).map_err(|err| {
            format!("{path}.swarm.to contains invalid alias {recipient:?}: {err}")
        })?;
        if step.bootstrap.is_none()
            && step.key.is_none()
            && !aliases.contains_key(recipient.as_str())
        {
            return Err(format!(
                "{path}.swarm.to references unknown member alias {recipient:?}"
            ));
        }
    }
    Ok(())
}

/// `Policy` spec (§6.1): Cedar text applied to the org or one project.
#[derive(
    CustomResource, Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[kube(
    group = "daimyo.shdr.ch",
    version = "v1alpha1",
    kind = "Policy",
    namespaced = true,
    status = "Status",
    shortname = "dpol"
)]
#[serde(rename_all = "camelCase")]
pub struct PolicySpec {
    /// Project the policy applies to; absent means the whole org.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Cedar policy text: a policy set of several `permit` / `forbid`
    /// statements with optional annotations. A statement annotated
    /// `@id("...")` keeps that id; any other statement is named
    /// `<name>#<n>` with the `Policy` name and the 0-based statement index.
    pub text: String,
}

#[cfg(test)]
mod workflow_tests {
    use super::*;
    use serde_json::json;

    /// The §11.2 example, copied from the spec.
    const SECTION_11_2: &str = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Workflow
metadata: { name: staging-attack, namespace: org-seven30 }
spec:
  project: siege
  input:
    schema: { type: object, required: [product, stagingUrl, sha], properties: { product: {type: string}, stagingUrl: {type: string}, sha: {type: string} } }
  triggers:
    - subject: daimyo.seven30.ext.ci
      filter: 'event.data.status == "smoke_passed"'
      input: '{"product": event.data.product, "stagingUrl": event.data.url, "sha": event.data.sha}'
  timeout: 6h
  steps:
    - id: attack
      agent: { agent: siege, operation: attack, input: '{"stagingUrl": input.stagingUrl, "repo": "seven30/" + input.product, "sha": input.sha}' }
      timeout: 2h
    - id: triage
      map:
        items: 'steps.attack.output.findings'
        maxConcurrency: 5
        steps:
          - id: review
            approval:
              title: '"Siege finding: " + item.title'
              assignees: ["group:seven30-developer"]
              form: { $ref: "configmap://siege-schemas/triage.form.json" }
              decisions: [accept, reject]
            timeout: 72h
          - id: file
            condition: 'steps.review.output.decision == "accept"'
            then:
              - id: issue
                agent: { agent: siege, operation: file-issue, input: '{"finding": item, "notes": steps.review.output.values.notes}' }
"#;

    #[test]
    fn agent_step_validates_priority_and_collects_fairness_key() {
        let mk = |extra: &str| -> Workflow {
            serde_yaml::from_str(&format!(
                "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Workflow\nmetadata: {{ name: wf }}\nspec:\n  project: siege\n  input: {{ schema: {{ type: object }} }}\n  steps:\n    - id: pick\n      agent: {{ agent: triage, operation: decide, input: 'input'{extra} }}\n"
            ))
            .unwrap()
        };
        let valid = mk(", priority: 1, fairnessKey: '\"triage-\" + run.id'");
        assert!(valid.spec.validate().is_ok());
        let paths: Vec<_> = valid
            .spec
            .cel_expressions()
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        assert!(paths.contains(&"steps.pick.agent.fairnessKey".to_owned()));
        assert!(mk(", priority: 0").spec.validate().is_err());
        assert!(mk(", priority: 6").spec.validate().is_err());
        assert!(
            mk(", priority: 1, session: { key: '\"s-\" + run.id' }")
                .spec
                .validate()
                .is_err()
        );
        assert!(
            mk(", fairnessKey: '\"k\"', session: { key: '\"s-\" + run.id' }")
                .spec
                .validate()
                .is_err()
        );
    }

    #[test]
    fn section_11_2_deserializes_and_round_trips() {
        let workflow: Workflow = serde_yaml::from_str(SECTION_11_2).unwrap();
        assert_eq!(workflow.metadata.name.as_deref(), Some("staging-attack"));
        assert_eq!(workflow.spec.project.as_str(), "siege");
        assert_eq!(workflow.spec.timeout.unwrap().as_secs(), 6 * 3600);
        assert_eq!(workflow.spec.triggers.len(), 1);
        assert_eq!(
            workflow.spec.triggers[0].filter.as_deref(),
            Some("event.data.status == \"smoke_passed\"")
        );
        assert_eq!(workflow.spec.steps.len(), 2);
        assert!(matches!(workflow.spec.steps[0].kind, StepKind::Agent(_)));
        assert_eq!(workflow.spec.steps[0].timeout.unwrap().as_secs(), 2 * 3600);
        let StepKind::Map(map) = &workflow.spec.steps[1].kind else {
            panic!("triage is a map step");
        };
        assert_eq!(map.items, "steps.attack.output.findings");
        assert_eq!(map.max_concurrency, 5);
        assert!(matches!(map.steps[0].kind, StepKind::Approval(_)));
        assert_eq!(map.steps[0].timeout.unwrap().as_secs(), 72 * 3600);
        let StepKind::Condition {
            condition, then, ..
        } = &map.steps[1].kind
        else {
            panic!("file is a condition step");
        };
        assert_eq!(condition, "steps.review.output.decision == \"accept\"");
        assert_eq!(then.len(), 1);
        assert!(matches!(then[0].kind, StepKind::Agent(_)));

        assert!(
            workflow.spec.validate().is_ok(),
            "{:?}",
            workflow.spec.validate()
        );
        let paths: Vec<_> = workflow
            .spec
            .cel_expressions()
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        assert_eq!(
            paths,
            vec![
                "triggers[0].filter",
                "triggers[0].input",
                "steps.attack.agent.input",
                "steps.triage.map.items",
                "steps.triage.map.steps.review.approval.title",
                "steps.triage.map.steps.file.condition",
                "steps.triage.map.steps.file.then.issue.agent.input",
            ]
        );

        let rendered = serde_yaml::to_string(&workflow).unwrap();
        let again: Workflow = serde_yaml::from_str(&rendered).unwrap();
        assert_eq!(again.spec, workflow.spec);
    }

    #[test]
    fn machine_recovery_edges_are_validated_and_compiled() {
        let spec = |edges: Value| {
            serde_json::from_value::<WorkflowSpec>(serde_json::json!({
                "project":"demo","input":{"schema":{}},
                "steps":[{"id":"flow","machine":{"initial":"work","maxTransitions":2,"states":{
                    "work":{"transitions":[{"to":"finish"}],"onFailure":edges},
                    "finish":{"return":"state.input"}
                }}}]
            }))
            .unwrap()
        };
        let w = spec(
            serde_json::json!([{"when":"error.code == 'timeout'","with":"error.path","to":"finish"}]),
        );
        w.validate().unwrap();
        for (field, expr) in [("when", "error.code == 'timeout'"), ("with", "error.path")] {
            assert!(w.cel_expressions().contains(&(
                format!("steps.flow.machine.states.work.onFailure[0].{field}"),
                expr
            )));
        }
        let wire = serde_json::to_value(&w).unwrap();
        let states = &wire["steps"][0]["machine"]["states"];
        assert!(states["finish"].get("onFailure").is_none());
        assert_eq!(states["work"]["onFailure"][0]["to"], "finish");
        for invalid in [
            serde_json::json!([{"to":"missing"}]),
            serde_json::json!([{"to":"finish"},{"to":"work"}]),
        ] {
            assert!(spec(invalid).validate().unwrap_err().contains("onFailure"));
        }
        let on_limit_with_recovery: WorkflowSpec = serde_json::from_value(serde_json::json!({
            "project":"demo","input":{"schema":{}},
            "steps":[{"id":"flow","machine":{"initial":"work","maxTransitions":2,"onLimit":"finish","states":{
                "work":{"transitions":[{"to":"work"}]},
                "finish":{"return":"state.input","onFailure":[{"to":"work"}]}
            }}}]
        }))
        .unwrap();
        assert!(
            on_limit_with_recovery
                .validate()
                .unwrap_err()
                .contains("onLimit")
        );
    }

    #[test]
    fn approval_wait_accepts_exactly_one_selector_and_collects_cel() {
        use serde_json::json;
        let spec = |selection: Value| {
            serde_json::from_value::<WorkflowSpec>(json!({
                "project":"demo","input":{"schema":{}},
                "steps":[{"id":"human","await":{"any":[{"approval":selection}]}}]
            }))
            .unwrap()
        };
        for (source, expr) in [
            (json!("input.id"), "input.id"),
            (json!({"id":"input.id"}), "input.id"),
            (
                json!({"ids":"run.openHandles.approvals","mode":"any"}),
                "run.openHandles.approvals",
            ),
            (json!({"ids":"input.ids","mode":"all"}), "input.ids"),
        ] {
            let w = spec(source);
            w.validate().unwrap();
            assert_eq!(w.cel_expressions()[0].1, expr);
        }
        for invalid in [
            json!({}),
            json!({"id":"a","ids":"b"}),
            json!({"ids":"input.ids","mode":"one"}),
        ] {
            assert!(spec(invalid).validate().is_err());
        }
    }

    #[test]
    fn workflow_lease_accepts_literal_and_cel_resources_only_in_its_project() {
        let spec = |resource: &str| {
            serde_json::from_value::<WorkflowSpec>(json!({
                "project":"tests","input":{"schema":{"type":"object"}},
                "steps":[{"id":"take","acquireLease":{"resource":resource}}]
            }))
            .unwrap()
        };
        spec("repo/main").validate().unwrap();
        spec("=input.resource").validate().unwrap();
        spec(&"x".repeat(256)).validate().unwrap();
        for invalid in [
            "",
            "=  ",
            "repo/../main",
            "/main",
            "repo//main",
            &"x".repeat(257),
        ] {
            assert!(spec(invalid).validate().is_err());
        }
        assert!(
            serde_json::from_value::<WorkflowStep>(json!({
                "id":"take","acquireLease":{"resource":"repo","scope":"org"}
            }))
            .is_err()
        );
    }

    #[test]
    fn validate_rejects_duplicate_ids_and_zero_limits() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": [
                {"id": "a", "timer": {"duration": "1s"}},
                {"id": "a", "timer": {"duration": "1s"}}
            ]
        }))
        .unwrap();
        assert!(spec.validate().unwrap_err().contains("duplicated"));

        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": []
        }))
        .unwrap();
        assert!(
            spec.validate()
                .unwrap_err()
                .contains("neither steps nor a script")
        );

        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": [{"id": "each", "map": {"items": "input.xs", "maxConcurrency": 0, "steps": [
                {"id": "one", "timer": {"duration": "1s"}}
            ]}}]
        }))
        .unwrap();
        assert!(spec.validate().unwrap_err().contains("maxConcurrency"));

        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": [{"id": "again", "loop": {"while": "false", "maxIterations": 0, "steps": [
                {"id": "one", "timer": {"duration": "1s"}}
            ]}}]
        }))
        .unwrap();
        assert!(spec.validate().unwrap_err().contains("maxIterations"));
    }

    #[test]
    fn policy_spec_carries_optional_project_and_text() {
        let spec: PolicySpec = serde_json::from_value(json!({
            "project": "siege",
            "text": "permit(principal, action, resource);"
        }))
        .unwrap();
        assert_eq!(spec.project.as_deref(), Some("siege"));
        let rendered = serde_json::to_value(&spec).unwrap();
        assert_eq!(rendered["text"], "permit(principal, action, resource);");

        let org_wide: PolicySpec =
            serde_json::from_value(json!({"text": "permit(principal, action, resource);"}))
                .unwrap();
        assert!(org_wide.project.is_none());
        assert!(serde_json::to_value(&org_wide).unwrap()["project"].is_null());
    }

    #[test]
    fn webhook_verify_hmac_supports_legacy_and_parameterized_camel_case() {
        let legacy: WebhookVerify = serde_json::from_value(json!({
            "hmacSha256": { "secret": "orgs/seven30/webhooks/ci" }
        }))
        .unwrap();
        assert_eq!(
            legacy,
            WebhookVerify::HmacSha256 {
                secret: "orgs/seven30/webhooks/ci".to_owned(),
                header: None,
                timestamp_header: None,
                separator: None,
                prefix: None,
            }
        );
        let legacy_json = serde_json::to_value(&legacy).unwrap();
        assert_eq!(
            legacy_json,
            json!({"hmacSha256": {"secret": "orgs/seven30/webhooks/ci"}})
        );

        let grafana: WebhookVerify = serde_json::from_value(json!({
            "hmacSha256": {
                "secret": "orgs/seven30/webhooks/grafana",
                "header": "X-Grafana-Alerting-Signature",
                "timestampHeader": "X-Grafana-Alerting-Timestamp",
                "separator": ":",
                "prefix": ""
            }
        }))
        .unwrap();
        assert_eq!(
            grafana,
            WebhookVerify::HmacSha256 {
                secret: "orgs/seven30/webhooks/grafana".to_owned(),
                header: Some("X-Grafana-Alerting-Signature".to_owned()),
                timestamp_header: Some("X-Grafana-Alerting-Timestamp".to_owned()),
                separator: Some(":".to_owned()),
                prefix: Some(String::new()),
            }
        );
        let grafana_json = serde_json::to_value(&grafana).unwrap();
        assert_eq!(
            grafana_json["hmacSha256"]["timestampHeader"],
            "X-Grafana-Alerting-Timestamp"
        );
        assert_eq!(grafana_json["hmacSha256"]["prefix"], "");
    }

    #[test]
    fn workflow_trigger_key_overlap_cooldown_and_batch_window_validate_and_collect_cel() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "triggers": [{
                "subject": "daimyo.seven30.ext.grafana",
                "filter": "event.data.status == \"firing\"",
                "key": "event.data.commonLabels.alertname",
                "onOverlap": "queue",
                "cooldown": "30m",
                "batchWindow": "45s",
                "batchMaxEvents": 25,
                "input": "{\"events\": events}"
            }],
            "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
        }))
        .unwrap();
        assert!(spec.validate().is_ok(), "{:?}", spec.validate());
        assert_eq!(spec.triggers[0].on_overlap, Some(TriggerOverlap::Queue));
        assert_eq!(spec.triggers[0].cooldown.unwrap().as_secs(), 30 * 60);
        assert_eq!(spec.triggers[0].batch_window.unwrap().as_secs(), 45);
        assert_eq!(spec.triggers[0].batch_max_events, Some(25));
        assert_eq!(spec.triggers[0].max_batch_events(), 25);

        let paths: Vec<_> = spec.cel_expressions().into_iter().map(|(p, _)| p).collect();
        assert_eq!(
            paths,
            vec!["triggers[0].filter", "triggers[0].input", "triggers[0].key",]
        );

        // batchMaxEvents == 0 is rejected.
        let zero: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "triggers": [{
                "subject": "daimyo.seven30.ext.grafana",
                "batchWindow": "10s",
                "batchMaxEvents": 0
            }],
            "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
        }))
        .unwrap();
        assert!(zero.validate().unwrap_err().contains("batchMaxEvents"));

        // batchMaxEvents > 500 is rejected.
        let too_high: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "triggers": [{
                "subject": "daimyo.seven30.ext.grafana",
                "batchWindow": "10s",
                "batchMaxEvents": 501
            }],
            "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
        }))
        .unwrap();
        assert!(too_high.validate().unwrap_err().contains("batchMaxEvents"));
    }

    #[test]
    fn workflow_call_step_validates_grants_and_collects_cel_expressions() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "grants": [
                {
                    "name": "gitlab",
                    "http": {
                        "baseUrl": "https://gitlab.example/api/v4",
                        "pathPrefixes": ["/projects/1/issues"],
                        "auth": {
                            "secret": {
                                "secret": {"path": "orgs/seven30/gitlab", "key": "token"},
                                "header": {"name": "PRIVATE-TOKEN"}
                            }
                        }
                    }
                },
                {
                    "name": "clickstack",
                    "mcp": {
                        "url": "http://clickstack.svc:8080/mcp",
                        "tools": ["search_logs"]
                    }
                }
            ],
            "steps": [
                {
                    "id": "fetch_logs",
                    "call": {
                        "grant": "clickstack",
                        "tool": "search_logs",
                        "arguments": "{\"query\": input.service}",
                        "headers": {"X-Trace": "input.traceId"},
                        "timeout": "15s"
                    }
                },
                {
                    "id": "post_issue",
                    "call": {
                        "grant": "gitlab",
                        "method": "POST",
                        "path": "\"/projects/1/issues\"",
                        "headers": {"X-Idempotency": "input.key"},
                        "body": "{\"title\": input.title}"
                    }
                }
            ]
        }))
        .unwrap();
        assert!(spec.validate().is_ok(), "{:?}", spec.validate());
        let paths: Vec<_> = spec.cel_expressions().into_iter().map(|(p, _)| p).collect();
        assert_eq!(
            paths,
            vec![
                "steps.fetch_logs.call.headers.X-Trace",
                "steps.fetch_logs.call.arguments",
                "steps.post_issue.call.path",
                "steps.post_issue.call.headers.X-Idempotency",
                "steps.post_issue.call.body",
            ]
        );

        // Unknown grant is rejected.
        let unknown: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "steps": [{"id": "c", "call": {"grant": "missing", "path": "\"/\""}}]
        }))
        .unwrap();
        assert!(unknown.validate().unwrap_err().contains("unknown grant"));

        // MCP grant without tool is rejected.
        let missing_tool: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "grants": [{"name": "m", "mcp": {"url": "http://m.svc/mcp"}}],
            "steps": [{"id": "c", "call": {"grant": "m"}}]
        }))
        .unwrap();
        assert!(missing_tool.validate().unwrap_err().contains("tool"));

        // MCP tool outside allowlist is rejected.
        let disallowed_tool: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "grants": [{"name": "m", "mcp": {"url": "http://m.svc/mcp", "tools": ["allowed_tool"]}}],
            "steps": [{"id": "c", "call": {"grant": "m", "tool": "forbidden_tool"}}]
        }))
        .unwrap();
        assert!(
            disallowed_tool
                .validate()
                .unwrap_err()
                .contains("not allowed")
        );
    }

    #[test]
    fn grant_auth_oauth2_client_credentials_serializes_clean_camel_case_and_exposes_secret_ref() {
        let grant: GrantSpec = serde_json::from_value(json!({
            "name": "cicada",
            "http": {
                "baseUrl": "https://cicada.example",
                "pathPrefixes": ["/v1/goals"],
                "auth": {
                    "oauth2ClientCredentials": {
                        "tokenUrl": "https://auth.example/realms/seven30/protocol/openid-connect/token",
                        "clientId": "cicada-automation",
                        "clientSecret": {
                            "path": "orgs/seven30/cicada",
                            "key": "client_secret"
                        },
                        "scope": "openid profile"
                    }
                }
            }
        }))
        .unwrap();

        let rendered = serde_json::to_value(&grant).unwrap();
        let oauth = &rendered["http"]["auth"]["oauth2ClientCredentials"];
        assert_eq!(
            oauth["tokenUrl"],
            "https://auth.example/realms/seven30/protocol/openid-connect/token"
        );
        assert_eq!(oauth["clientId"], "cicada-automation");
        assert_eq!(oauth["clientSecret"]["path"], "orgs/seven30/cicada");
        assert_eq!(oauth["clientSecret"]["key"], "client_secret");
        assert_eq!(oauth["scope"], "openid profile");

        let refs: Vec<_> = grant.secret_refs().collect();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].path, "orgs/seven30/cicada");
        assert_eq!(refs[0].key, "client_secret");
    }

    #[test]
    fn owned_swarm_bootstrap_has_no_implicit_kickoff_or_wait_policy() {
        let parse = |swarm| {
            serde_json::from_value::<WorkflowSpec>(json!({
            "project":"research","input":{"schema":{"type":"object"}},"steps":[{"id":"pool","swarm":swarm}]
        })).unwrap()
        };
        let create = parse(json!({"wait":false,"bootstrap":"input.pool"}));
        create.validate().unwrap();
        assert_eq!(
            create.cel_expressions(),
            vec![("steps.pool.swarm.bootstrap".to_owned(), "input.pool")]
        );
        for invalid in [
            json!({"wait":false,"to":["lead"]}),
            json!({"wait":false,"prompt":"'hello'"}),
            json!({"wait":false,"onBusy":"queue"}),
            json!({"wait":false,"closeOnComplete":false}),
            json!({"wait":false,"outputSchema":{}}),
            json!({"wait":true,"bootstrap":"input.pool"}),
            json!({"onParentClose":"cancel"}),
            json!({"members":[{"agent":"lead","operation":"chat"}]}),
        ] {
            assert!(parse(invalid.clone()).validate().is_err(), "{invalid}");
        }
    }

    #[test]
    fn swarm_step_validates_and_collects_cel() {
        let valid: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "steps": [{
                "id": "investigate",
                "swarm": {
                    "key": "'incident:' + input.id",
                    "onClosed": "recreate",
                    "ttl": "2h",
                    "budgetUsd": 3.5,
                    "members": [
                        {"agent": "analyst", "operation": "chat", "alias": "lead", "endpoint": "\"stable\"", "warm": true}
                    ],
                    "to": ["lead", "dynamic-member"],
                    "prompt": "\"Investigate \" + input.id"
                }
            }]
        }))
        .unwrap();
        assert!(valid.validate().is_ok(), "{:?}", valid.validate());
        let cel_paths: Vec<_> = valid
            .cel_expressions()
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        assert_eq!(
            cel_paths,
            vec![
                "steps.investigate.swarm.key",
                "steps.investigate.swarm.prompt",
                "steps.investigate.swarm.members[0].endpoint",
            ]
        );

        // Ephemeral swarm rejects unknown `to` alias at validation time.
        let unknown_to: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "steps": [{
                "id": "investigate",
                "swarm": {
                    "members": [{"agent": "analyst", "operation": "chat"}],
                    "to": ["missing"],
                    "prompt": "\"go\""
                }
            }]
        }))
        .unwrap();
        assert!(
            unknown_to
                .validate()
                .unwrap_err()
                .contains("unknown member alias")
        );

        // Duplicate member alias rejected.
        let dup_alias: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "steps": [{
                "id": "investigate",
                "swarm": {
                    "members": [
                        {"agent": "analyst", "operation": "chat", "alias": "lead"},
                        {"agent": "verifier", "operation": "chat", "alias": "lead"}
                    ],
                    "to": ["lead"],
                    "prompt": "\"go\""
                }
            }]
        }))
        .unwrap();
        assert!(
            dup_alias
                .validate()
                .unwrap_err()
                .contains("duplicate alias")
        );

        // Reserved "owner" member alias rejected.
        let reserved: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "steps": [{
                "id": "investigate",
                "swarm": {
                    "members": [{"agent": "analyst", "operation": "chat", "alias": "owner"}],
                    "to": ["owner"],
                    "prompt": "\"go\""
                }
            }]
        }))
        .unwrap();
        assert!(reserved.validate().is_err());
    }

    #[test]
    fn validate_lease_groups_allows_scoped_turn_pools_and_rejects_ambiguity() {
        let valid: BTreeMap<String, LeaseGroup> = serde_json::from_value(json!({
            "cicada-triage": {"capacity": 3, "projects": ["cicada"]},
            "cicada-stateless": {
                "capacity": 6,
                "projects": ["cicada"],
                "agents": ["reviewer", "reviewer-agy", "lead"],
                "lifetime": "turn",
                "preferredOperations": ["audit-release"]
            },
            "cicada-agents": {
                "capacity": 8,
                "projects": ["cicada"],
                "lifetime": "turn"
            }
        }))
        .unwrap();
        assert!(validate_lease_groups(&valid).is_empty(), "{valid:?}");

        let dup_agent: BTreeMap<String, LeaseGroup> = serde_json::from_value(json!({
            "pool-a": {"capacity": 2, "projects": ["cicada"], "agents": ["reviewer"], "lifetime": "turn"},
            "pool-b": {"capacity": 2, "projects": ["cicada"], "agents": ["reviewer"], "lifetime": "turn"}
        }))
        .unwrap();
        assert!(!validate_lease_groups(&dup_agent).is_empty());

        let bad_explicit: BTreeMap<String, LeaseGroup> = serde_json::from_value(json!({
            "pool-a": {"capacity": 2, "projects": ["cicada"], "agents": ["reviewer"]}
        }))
        .unwrap();
        assert!(!validate_lease_groups(&bad_explicit).is_empty());
    }
}
