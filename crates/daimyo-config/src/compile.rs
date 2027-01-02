//! Pure compilation of an `Agent` plus a config bundle into a revision (§6.2).

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use k8s_openapi::api::core::v1::ConfigMap;
use kube::Api;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use daimyo_types::crd::{
    AgentSpec, Condition, ConfigRef, DurabilitySpec, Duration, GrantSpec, HarnessKind,
    OperationSpec, Resources, SANDBOX_TTL_MAX_SECS, SandboxClassSpec, SchemaRef,
    WORKSPACE_MAX_BYTES,
};
use daimyo_types::git_pattern::RepoPattern;
use daimyo_types::ids::OperationName;
use daimyo_types::memory::MemoryMount;
use daimyo_types::mounts::AgentMount;
use daimyo_types::quantity;
use daimyo_types::tool_policy::ToolPolicyEntry;

use crate::harness::{self, HarnessImages};

/// Machine-readable reasons a revision is not `Ready` (§6.2).
pub mod reason {
    /// The image reference is not pinned to a digest.
    pub const IMAGE_NOT_DIGEST: &str = "ImageNotDigest";
    /// No molecule runner enforces a restriction the agent's Git write
    /// grants set.
    pub const GIT_RESTRICTION_UNSUPPORTED: &str = "GitRestrictionUnsupported";
    /// A JSON Schema does not compile.
    pub const SCHEMA_INVALID: &str = "SchemaInvalid";
    /// The pinned config bundle version does not exist.
    pub const BUNDLE_VERSION_MISSING: &str = "BundleVersionMissing";
    /// A storage-backed config bundle version could not be read or verified.
    pub const BUNDLE_STORAGE_ERROR: &str = "BundleStorageError";
    /// Two operations share a name.
    pub const DUPLICATE_OPERATION: &str = "DuplicateOperation";
    /// A `configmap://` schema reference could not be resolved.
    pub const SCHEMA_REF_MISSING: &str = "SchemaRefMissing";
    /// No passing attestation exists for the revision's image digest and contract.
    pub const ATTESTATION_MISSING: &str = "AttestationMissing";
    /// A passing attestation for the revision's image digest and contract was
    /// revoked, and no other passing attestation stands (I-D3).
    pub const ATTESTATION_REVOKED: &str = "AttestationRevoked";
    /// An image agent's operation declares no input or output schema.
    pub const SCHEMA_MISSING: &str = "SchemaMissing";
    /// The agent sets both `image` and `harness` (§6.3).
    pub const HARNESS_AND_IMAGE: &str = "HarnessAndImage";
    /// The agent sets neither `image` nor `harness`.
    pub const IMAGE_MISSING: &str = "ImageMissing";
    /// The server has no image configured for the harness kind and the agent
    /// pins no `harness.image` (§6.3).
    pub const HARNESS_IMAGE_MISSING: &str = "HarnessImageMissing";
    /// The harness model alias is in no model grant (§6.3).
    pub const HARNESS_MODEL_NOT_GRANTED: &str = "HarnessModelNotGranted";
    /// A harness model slot alias is in no model grant (§6.3).
    pub const HARNESS_MODEL_SLOT_NOT_GRANTED: &str = "HarnessModelSlotNotGranted";
    /// A harness model slot the kind's CLI has no dial for (§6.3).
    pub const HARNESS_MODEL_SLOT_UNSUPPORTED: &str = "HarnessModelSlotUnsupported";
    /// The harness system prompt ConfigMap key could not be resolved.
    pub const PROMPT_REF_MISSING: &str = "PromptRefMissing";
    /// A harness skill is missing from the bundle or has an invalid path.
    pub const SKILL_INVALID: &str = "SkillInvalid";
    /// A harness agent definition is missing from the bundle or has an invalid name.
    pub const AGENT_DEFINITION_INVALID: &str = "AgentDefinitionInvalid";
    /// An image agent's operation sets `promptTemplate`, which only harness agents use.
    pub const PROMPT_TEMPLATE_WITHOUT_HARNESS: &str = "PromptTemplateWithoutHarness";
    /// A grant reads an OpenBao secret outside the org's `spec.secrets.openbaoPath` (§7.5).
    pub const SECRET_OUTSIDE_ORG: &str = "SecretOutsideOrg";
    /// `Agent.spec.durability.maxResumes` is outside 1–10 (§8.7).
    pub const DURABILITY_INVALID: &str = "DurabilityInvalid";
    /// A tool permission policy entry is malformed: an `auto` policy with no
    /// `when` rule, or an empty tool name (§9.4).
    pub const TOOL_POLICY_INVALID: &str = "ToolPolicyInvalid";
    /// An `Org.spec.tokenExchange` rule has an empty `from` or `to`, or would
    /// exchange a token into the Daimyo API's own audience (§7.6).
    pub const TOKEN_EXCHANGE_INVALID: &str = "TokenExchangeInvalid";
    /// `Org.spec.leaseGroups` has a bad group name or priority, or limits the turns of one
    /// project in two groups.
    pub const LEASE_GROUPS_INVALID: &str = "LeaseGroupsInvalid";
    /// A valid `Policy` CR's policy id is already held by an earlier CR of its
    /// org, or by a baseline policy: the CR is left out of the org's set (§7.4).
    pub const POLICY_ID_CONFLICT: &str = "PolicyIdConflict";
    /// A `memory` store name is not a valid store name (§11c.3).
    pub const MEMORY_STORE_INVALID: &str = "MemoryStoreInvalid";
    /// One agent attaches the same memory store twice (§11c.3).
    pub const DUPLICATE_MEMORY_STORE: &str = "DuplicateMemoryStore";
    /// An agent attaches more memory stores than §17 allows.
    pub const MEMORY_LIMIT: &str = "MemoryLimit";
    /// A memory mount names a store another project owns: a store is
    /// project-scoped, so a mount names one in the agent's own project (§11c.3).
    pub const MEMORY_MOUNT_INVALID: &str = "MemoryMountInvalid";
    /// An `Agent` takes the name of a built-in platform agent (§11.5).
    pub const RESERVED_AGENT_NAME: &str = "ReservedAgentName";
    /// The CR's org is not an `Org` this install serves: the `Org` is absent
    /// or lacks this install's instance label (§6.1, §18.1). Nothing is mirrored.
    pub const ORG_NOT_SERVED: &str = "OrgNotServed";
    /// An `Org` is being deleted without the `daimyo.shdr.ch/confirm-delete`
    /// annotation naming it, so its finalizer holds the delete (§6.1).
    pub const DELETE_BLOCKED: &str = "DeleteBlocked";
    /// A `SandboxClass` exceeds a §17 maximum (TTL 24 h, workspace 20 GiB) or
    /// its `defaultTtl` exceeds its `maxTtl`.
    pub const LIMIT_EXCEEDED: &str = "LimitExceeded";
    /// A `SandboxClass` image source is unusable: both `image` and
    /// `imageRepository` set, neither set, or an `imageRepository` that is
    /// not a repository reference (empty, or carrying a tag or digest).
    pub const IMAGE_REPOSITORY_INVALID: &str = "ImageRepositoryInvalid";
    /// The object does not decode into the controller's types; the
    /// condition message is the decode error.
    pub const INVALID_SPEC: &str = "InvalidSpec";
    /// A tunnel grant declaration is invalid (bad scheme, empty allowlist, or reserved port).
    pub const TUNNEL_INVALID: &str = "TunnelInvalid";
    /// A git repository pattern is malformed or outside the org allowlist.
    pub const GIT_GRANT_INVALID: &str = "GitGrantInvalid";
    /// A Kubernetes ServiceAccount is malformed or outside the org allowlist.
    pub const KUBERNETES_GRANT_INVALID: &str = "KubernetesGrantInvalid";
    /// An `mcp` grant takes a name the sidecar reserves for a built-in MCP server.
    pub const GRANT_NAME_RESERVED: &str = "GrantNameReserved";
    /// A file rule of an `mcp` grant is malformed, names no `http` grant of
    /// the agent, or names a tool outside the grant's allowlist (§9.6).
    pub const FILE_RULE_INVALID: &str = "FileRuleInvalid";
    /// A mount's name, claim or `subPath` is invalid, or a name repeats (§11c.4).
    pub const MOUNT_INVALID: &str = "MountInvalid";
    /// A harness agent declares something its kind cannot run, e.g. a
    /// `kubernetes` grant on a molecule agent (SPEC-0003 §10).
    pub const HARNESS_UNSUPPORTED: &str = "HarnessUnsupported";
    /// An external agent requests a capability outside its trust boundary.
    pub const EXTERNAL_AGENT_GRANT_DENIED: &str = "ExternalAgentGrantDenied";
    /// Validation passed.
    pub const VALID: &str = "Valid";
}

/// One condition reason the compiler emits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConditionReason {
    /// The image is not `name@sha256:<hex>`.
    ImageNotDigest,
    /// A schema failed to compile.
    SchemaInvalid,
    /// `Agent.spec.config.version` is absent from the bundle.
    BundleVersionMissing,
    /// An operation name appears twice.
    DuplicateOperation,
    /// A ConfigMap schema reference resolved to nothing.
    SchemaRefMissing,
    /// No passing attestation exists for the revision's image digest and contract.
    AttestationMissing,
    /// A passing attestation for the revision's image digest and contract was
    /// revoked, and no other passing attestation stands (I-D3).
    AttestationRevoked,
    /// An image agent's operation has no input or output schema.
    SchemaMissing,
    /// Both `image` and `harness` are set.
    HarnessAndImage,
    /// Neither `image` nor `harness` is set.
    ImageMissing,
    /// No server-configured image exists for the harness kind and the agent
    /// pins no `harness.image`.
    HarnessImageMissing,
    /// The harness model is in no model grant.
    HarnessModelNotGranted,
    /// A harness model slot is in no model grant.
    HarnessModelSlotNotGranted,
    /// A harness model slot the kind's CLI has no dial for.
    HarnessModelSlotUnsupported,
    /// The system prompt ConfigMap key resolved to nothing.
    PromptRefMissing,
    /// A skill is missing from the bundle or has an invalid path.
    SkillInvalid,
    /// An agent definition is missing from the bundle or has an invalid name.
    AgentDefinitionInvalid,
    /// `promptTemplate` on an image agent.
    PromptTemplateWithoutHarness,
    /// A grant secret path is not normalized or not under the org's OpenBao path.
    SecretOutsideOrg,
    /// `Agent.spec.durability.maxResumes` is outside 1–10 (§8.7).
    DurabilityInvalid,
    /// A tool policy entry is malformed (§9.4).
    ToolPolicyInvalid,
    /// A `memory` store name is not a valid store name (§11c.3).
    MemoryStoreInvalid,
    /// One agent attaches the same memory store twice (§11c.3).
    DuplicateMemoryStore,
    /// An agent attaches more memory stores than §17 allows.
    MemoryLimit,
    /// A memory mount names a store another project owns (§11c.3).
    MemoryMountInvalid,
    /// An `Agent` takes the name of a built-in platform agent (§11.5).
    ReservedAgentName,
    /// A tunnel grant declaration is invalid.
    TunnelInvalid,
    /// A git repository pattern is malformed or outside the org allowlist.
    GitGrantInvalid,
    /// A Kubernetes ServiceAccount is malformed or outside the org allowlist.
    KubernetesGrantInvalid,
    /// An `mcp` grant takes the name of a built-in sidecar MCP server.
    GrantNameReserved,
    /// A file rule of an `mcp` grant is invalid (§9.6).
    FileRuleInvalid,
    /// A mount is invalid (§11c.4).
    MountInvalid,
    /// A harness agent declares something its kind cannot run (SPEC-0003 §10).
    HarnessUnsupported,
    /// An external agent requests a capability outside its trust boundary.
    ExternalAgentGrantDenied,
}

impl ConditionReason {
    /// The reason string written on the condition.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ImageNotDigest => reason::IMAGE_NOT_DIGEST,
            Self::SchemaInvalid => reason::SCHEMA_INVALID,
            Self::BundleVersionMissing => reason::BUNDLE_VERSION_MISSING,
            Self::DuplicateOperation => reason::DUPLICATE_OPERATION,
            Self::SchemaRefMissing => reason::SCHEMA_REF_MISSING,
            Self::AttestationMissing => reason::ATTESTATION_MISSING,
            Self::AttestationRevoked => reason::ATTESTATION_REVOKED,
            Self::SchemaMissing => reason::SCHEMA_MISSING,
            Self::HarnessAndImage => reason::HARNESS_AND_IMAGE,
            Self::ImageMissing => reason::IMAGE_MISSING,
            Self::HarnessImageMissing => reason::HARNESS_IMAGE_MISSING,
            Self::HarnessModelNotGranted => reason::HARNESS_MODEL_NOT_GRANTED,
            Self::HarnessModelSlotNotGranted => reason::HARNESS_MODEL_SLOT_NOT_GRANTED,
            Self::HarnessModelSlotUnsupported => reason::HARNESS_MODEL_SLOT_UNSUPPORTED,
            Self::PromptRefMissing => reason::PROMPT_REF_MISSING,
            Self::SkillInvalid => reason::SKILL_INVALID,
            Self::AgentDefinitionInvalid => reason::AGENT_DEFINITION_INVALID,
            Self::PromptTemplateWithoutHarness => reason::PROMPT_TEMPLATE_WITHOUT_HARNESS,
            Self::SecretOutsideOrg => reason::SECRET_OUTSIDE_ORG,
            Self::DurabilityInvalid => reason::DURABILITY_INVALID,
            Self::ToolPolicyInvalid => reason::TOOL_POLICY_INVALID,
            Self::MemoryStoreInvalid => reason::MEMORY_STORE_INVALID,
            Self::DuplicateMemoryStore => reason::DUPLICATE_MEMORY_STORE,
            Self::MemoryLimit => reason::MEMORY_LIMIT,
            Self::MemoryMountInvalid => reason::MEMORY_MOUNT_INVALID,
            Self::ReservedAgentName => reason::RESERVED_AGENT_NAME,
            Self::TunnelInvalid => reason::TUNNEL_INVALID,
            Self::GitGrantInvalid => reason::GIT_GRANT_INVALID,
            Self::KubernetesGrantInvalid => reason::KUBERNETES_GRANT_INVALID,
            Self::GrantNameReserved => reason::GRANT_NAME_RESERVED,
            Self::FileRuleInvalid => reason::FILE_RULE_INVALID,
            Self::MountInvalid => reason::MOUNT_INVALID,
            Self::HarnessUnsupported => reason::HARNESS_UNSUPPORTED,
            Self::ExternalAgentGrantDenied => reason::EXTERNAL_AGENT_GRANT_DENIED,
        }
    }
}

/// Resolves ConfigMap keys in the agent's namespace: `configmap://<name>/<key>`
/// schema references (P3) and harness system prompts (§6.3).
///
/// Implementations look the key up in one namespace; the compiler does not
/// know whether that namespace is a cluster or a test map.
#[async_trait]
pub trait SchemaResolver: Send + Sync {
    /// Returns the text stored under `key` in ConfigMap `name`.
    ///
    /// `Ok(None)` means the ConfigMap or key does not exist.
    async fn resolve_text(
        &self,
        name: &str,
        key: &str,
    ) -> Result<Option<String>, SchemaResolveError>;

    /// Returns the JSON Schema stored at `configmap://<name>/<key>`.
    ///
    /// `Ok(None)` means the ConfigMap or key does not exist.
    async fn resolve(&self, name: &str, key: &str) -> Result<Option<Value>, SchemaResolveError> {
        let Some(raw) = self.resolve_text(name, key).await? else {
            return Ok(None);
        };
        serde_json::from_str(&raw)
            .map(Some)
            .map_err(|source| SchemaResolveError::NotJson {
                name: name.to_owned(),
                key: key.to_owned(),
                source,
            })
    }
}

/// A failure talking to the schema source, distinct from a missing reference.
#[derive(Debug, thiserror::Error)]
pub enum SchemaResolveError {
    /// The ConfigMap API call failed. The message is one sentence (the API
    /// status message), not the client's debug dump, because it lands on the
    /// agent's `Ready` condition.
    #[error("configmap {name}/{key} could not be read: {}", kube_failure(.source, .namespace))]
    Kube {
        /// ConfigMap name.
        name: String,
        /// Key inside the ConfigMap.
        key: String,
        /// Namespace the ConfigMap was read from (`org-<org>`).
        namespace: String,
        /// The underlying client error.
        #[source]
        source: kube::Error,
    },
    /// The ConfigMap held text that is not JSON.
    #[error("configmap {name}/{key} is not valid JSON: {source}")]
    NotJson {
        /// ConfigMap name.
        name: String,
        /// Key inside the ConfigMap.
        key: String,
        /// The parse error.
        #[source]
        source: serde_json::Error,
    },
}

/// Describes a failed ConfigMap read for a condition message.
fn kube_failure(err: &kube::Error, namespace: &str) -> String {
    match err {
        kube::Error::Api(status) if status.code == 403 => {
            let org = namespace.strip_prefix("org-").unwrap_or(namespace);
            format!(
                "org {org} has no config-namespace RBAC; add it to orgs[] (daimyo-server may not read ConfigMaps in {namespace}: 403 Forbidden)"
            )
        }
        kube::Error::Api(status) if !status.message.is_empty() => {
            format!("{} ({})", status.message, status.code)
        }
        kube::Error::Api(status) => {
            format!("the API server answered {} {}", status.code, status.reason)
        }
        other => other.to_string(),
    }
}

/// Resolves schema refs from ConfigMaps in one namespace (P3).
pub struct KubeConfigMapSchemas {
    api: Api<ConfigMap>,
    namespace: String,
}

impl KubeConfigMapSchemas {
    /// Resolves against ConfigMaps in `namespace`, the agent's `org-<org>`.
    pub fn new(client: kube::Client, namespace: &str) -> Self {
        Self {
            api: Api::namespaced(client, namespace),
            namespace: namespace.to_owned(),
        }
    }
}

#[async_trait]
impl SchemaResolver for KubeConfigMapSchemas {
    async fn resolve_text(
        &self,
        name: &str,
        key: &str,
    ) -> Result<Option<String>, SchemaResolveError> {
        let map = match self.api.get(name).await {
            Ok(map) => map,
            Err(kube::Error::Api(err)) if err.code == 404 => return Ok(None),
            Err(source) => {
                return Err(SchemaResolveError::Kube {
                    name: name.to_owned(),
                    key: key.to_owned(),
                    namespace: self.namespace.clone(),
                    source,
                });
            }
        };
        Ok(map.data.and_then(|mut data| data.remove(key)))
    }
}

/// An in-memory ConfigMap source for tests and for callers that already hold the maps.
#[derive(Clone, Debug, Default)]
pub struct InMemorySchemas {
    maps: BTreeMap<(String, String), String>,
}

impl InMemorySchemas {
    /// An empty resolver; every reference resolves to missing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores the schema at `configmap://<name>/<key>`.
    pub fn insert(&mut self, name: impl Into<String>, key: impl Into<String>, schema: Value) {
        self.insert_text(name, key, schema.to_string());
    }

    /// Stores raw text (e.g. a system prompt) under `key` in ConfigMap `name`.
    pub fn insert_text(
        &mut self,
        name: impl Into<String>,
        key: impl Into<String>,
        text: impl Into<String>,
    ) {
        self.maps.insert((name.into(), key.into()), text.into());
    }
}

#[async_trait]
impl SchemaResolver for InMemorySchemas {
    async fn resolve_text(
        &self,
        name: &str,
        key: &str,
    ) -> Result<Option<String>, SchemaResolveError> {
        Ok(self.maps.get(&(name.to_owned(), key.to_owned())).cloned())
    }
}

/// One compiled operation: name, resolved schemas and deadline.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledOperation {
    /// Operation name.
    pub name: OperationName,
    /// The input schema with every `configmap://` ref resolved.
    pub input_schema: Value,
    /// The output schema with every `configmap://` ref resolved.
    pub output_schema: Value,
    /// Operation deadline, when the spec set one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<Duration>,
}

/// The immutable content of a revision (§6.2).
///
/// `content_hash` is the SHA-256 of the canonical JSON of every other field, so
/// two revisions with the same hash are the same revision.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledRevision {
    /// Mandatory placement guarantees pinned with the revision.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requirements: Vec<daimyo_types::crd::PlacementGuarantee>,
    /// Pin the controller graph with the operation and grant contracts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_machine: Option<daimyo_types::machine::MachineDef>,
    /// Trust boundary pinned with the revision; legacy revisions are private.
    #[serde(default, skip_serializing_if = "private_trust")]
    pub trust: daimyo_types::crd::AgentTrust,
    /// Image reference, a digest once the revision is ready. For a harness
    /// agent, the agent's `harness.image` when set, else the server's
    /// built-in image for its kind (§6.3).
    pub image: String,
    /// The harness kind of a declarative agent (§6.3); `None` for image agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<HarnessKind>,
    /// Whether `image` is the agent's `harness.image` rather than the
    /// server's built-in harness image (§6.3): only a custom image needs an
    /// attestation for its digest.
    #[serde(default, skip_serializing_if = "is_false")]
    pub harness_image_custom: bool,
    /// Contract version, e.g. `v1`.
    pub contract: String,
    /// Operations with their schemas resolved.
    pub operations: Vec<CompiledOperation>,
    /// Container resources.
    pub resources: Resources,
    /// Declared grants, unchanged from the spec.
    pub grants: Vec<GrantSpec>,
    /// Sandbox classes the agent may request.
    pub sandboxes: Vec<String>,
    /// Operations of other agents this agent may call.
    pub calls: Vec<String>,
    /// Durability of the agent's tasks (§8.7); `None` means `onLost: fail`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<DurabilitySpec>,
    /// The bundle version this revision was compiled from, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<ConfigRef>,
    /// The resolved bundle contents; for a harness agent, the rendered
    /// harness config (`{"harness": {...}}`, §6.3).
    pub config_contents: Value,
    /// The harness built-in groups' policies (§9.4): one entry per enabled
    /// group, when the agent is a harness agent. `None` for image agents and
    /// for a harness agent with every group off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_policies: Option<Vec<ToolPolicyEntry>>,
    /// Memory stores attached to the agent's tasks and sessions (§11c.3).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<MemoryMount>,
    /// Claims mounted into the agent's tasks and sessions (§11c.4). Absent
    /// when empty, so a revision compiled before mounts hashes the same.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<AgentMount>,
    /// The agent's `git.author`, the commit attribution of its pods. Absent
    /// when unset, so a revision compiled before it hashes the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_author: Option<daimyo_types::crd::GitAuthor>,
    /// SHA-256 hex of the canonical JSON of the fields above.
    pub content_hash: String,
}

impl CompiledRevision {
    /// The pinned bundle version sent as `task.configVersion`; `0` without a bundle.
    pub fn config_version(&self) -> u32 {
        self.config.as_ref().map_or(0, |config| config.version)
    }

    /// Whether `model` is allowed by at least one `model` grant of this revision.
    pub fn allows_model(&self, model: &str) -> bool {
        self.grants
            .iter()
            .filter_map(|grant| grant.model.as_ref())
            .any(|grant| grant.models.iter().any(|alias| alias == model))
    }

    /// Effective model alias for a harness task under the precedence cascade:
    /// `agent.harness.model` <- `operation.harness.model` <- `task_model`.
    /// Returns `None` for non-harness (image) revisions.
    pub fn effective_harness_model(
        &self,
        operation: &OperationName,
        task_model: Option<&str>,
    ) -> Option<String> {
        self.harness?;
        let harness = self.config_contents.get("harness")?;
        if let Some(model) = task_model {
            return Some(model.to_owned());
        }
        let op_model = harness
            .get("operations")
            .and_then(Value::as_array)
            .and_then(|ops| {
                ops.iter()
                    .find(|op| op.get("name").and_then(Value::as_str) == Some(operation.as_str()))
            })
            .and_then(|op| op.get("harness"))
            .and_then(|ov| ov.get("model"))
            .and_then(Value::as_str);
        op_model
            .or_else(|| harness.get("model").and_then(Value::as_str))
            .map(str::to_owned)
    }

    /// Effective reasoning effort for a harness task under the precedence cascade:
    /// `agent.harness.reasoningEffort` <- `operation.harness.reasoningEffort` <- `task_effort`.
    /// Returns `None` when omitted throughout or for non-harness revisions.
    pub fn effective_reasoning_effort(
        &self,
        operation: &OperationName,
        task_effort: Option<&str>,
    ) -> Option<String> {
        self.harness?;
        let harness = self.config_contents.get("harness")?;
        if let Some(effort) = task_effort {
            return Some(effort.to_owned());
        }
        let op_effort = harness
            .get("operations")
            .and_then(Value::as_array)
            .and_then(|ops| {
                ops.iter()
                    .find(|op| op.get("name").and_then(Value::as_str) == Some(operation.as_str()))
            })
            .and_then(|op| op.get("harness"))
            .and_then(|ov| ov.get("reasoningEffort"))
            .and_then(Value::as_str);
        op_effort
            .or_else(|| harness.get("reasoningEffort").and_then(Value::as_str))
            .map(str::to_owned)
    }

    /// Narrowed LiteLLM model list for a harness task:
    /// `[effective_model, ...harness.models.{small,subagent,compaction,decision}, ...harness.fallbackModels]`
    /// deduplicated in order. Returns `None` for image agents (which keep
    /// their full declared grant model list untouched).
    pub fn harness_narrowed_models(
        &self,
        operation: &OperationName,
        task_model: Option<&str>,
    ) -> Option<Vec<String>> {
        let effective = self.effective_harness_model(operation, task_model)?;
        let mut models = Vec::new();
        if self.allows_model(&effective) {
            models.push(effective);
        }
        if let Some(slots) = self
            .config_contents
            .get("harness")
            .and_then(|h| h.get("models"))
            .and_then(Value::as_object)
        {
            for slot in daimyo_types::crd::HarnessModelSlot::ALL {
                if let Some(alias) = slots.get(slot.as_str()).and_then(Value::as_str)
                    && self.allows_model(alias)
                    && !models.iter().any(|existing| existing == alias)
                {
                    models.push(alias.to_owned());
                }
            }
        }
        if let Some(roles) = self.config_contents["harness"]["roleFallbacks"].as_object() {
            for alias in roles
                .values()
                .filter_map(Value::as_array)
                .flatten()
                .filter_map(Value::as_str)
            {
                if self.allows_model(alias) && !models.iter().any(|m| m == alias) {
                    models.push(alias.to_owned());
                }
            }
        }
        if let Some(fallbacks) = self
            .config_contents
            .get("harness")
            .and_then(|h| h.get("fallbackModels"))
            .and_then(Value::as_array)
        {
            for alias in fallbacks.iter().filter_map(Value::as_str) {
                if self.allows_model(alias) && !models.iter().any(|existing| existing == alias) {
                    models.push(alias.to_owned());
                }
            }
        }
        Some(models)
    }

    /// Sidecar model fallback chains derived from `harness.fallbackModels`.
    /// Maps the effective primary model to every distinct granted fallback
    /// alias in order, and maps any secondary slot alias that appears in
    /// `fallbackModels` to the tail following it (so subagents on `strong`
    /// also fail over to `balanced` when `fallbackModels: [strong, balanced]`).
    pub fn harness_model_fallbacks(
        &self,
        operation: Option<&OperationName>,
        task_model: Option<&str>,
    ) -> std::collections::BTreeMap<String, Vec<String>> {
        let mut out = std::collections::BTreeMap::new();
        let Some(harness) = self.config_contents.get("harness") else {
            return out;
        };
        let Some(raw) = harness.get("fallbackModels").and_then(Value::as_array) else {
            return out;
        };
        let ordered: Vec<String> = raw
            .iter()
            .filter_map(Value::as_str)
            .filter(|alias| self.allows_model(alias))
            .map(str::to_owned)
            .collect();
        if ordered.is_empty() {
            return out;
        }
        let primary = operation
            .and_then(|op| self.effective_harness_model(op, task_model))
            .or_else(|| {
                harness
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
        if let Some(primary) = primary {
            let chain: Vec<String> = ordered
                .iter()
                .filter(|alias| **alias != primary)
                .cloned()
                .collect();
            if !chain.is_empty() {
                out.insert(primary, chain);
            }
        }
        if let Some(slots) = harness.get("models").and_then(Value::as_object) {
            for slot in ["small", "subagent", "compaction"] {
                let Some(alias) = slots.get(slot).and_then(Value::as_str) else {
                    continue;
                };
                if out.contains_key(alias) {
                    continue;
                }
                if let Some(pos) = ordered.iter().position(|item| item == alias) {
                    let tail: Vec<String> = ordered[pos + 1..]
                        .iter()
                        .filter(|next| next.as_str() != alias)
                        .cloned()
                        .collect();
                    if !tail.is_empty() {
                        out.insert(alias.to_owned(), tail);
                    }
                }
            }
        }
        out
    }
}

/// Static validation of `sessions.machine` at admission (roadmap #9): every
/// state reachable, every target and operation declared, every CEL program
/// compiled, capabilities only narrowing the agent's own. Errors keep the
/// revision from going ready, naming the path; warnings are not reported here.
fn validate_session_machine(agent: &AgentSpec) -> Vec<Condition> {
    let Some(def) = agent.sessions.as_ref().and_then(|s| s.machine.as_ref()) else {
        return Vec::new();
    };
    // The operations the agent serves, a harness agent's default included.
    let operations: std::collections::BTreeSet<String> = agent
        .served_operations()
        .iter()
        .map(|op| op.name.as_str().to_owned())
        .collect();
    let env = daimyo_machine::Environment {
        operations: operations.clone(),
        ceiling: daimyo_types::machine::Capabilities {
            grants: Some(agent.grants.iter().map(|g| g.name.clone()).collect()),
            operations: Some(operations.into_iter().collect()),
            ..Default::default()
        },
    };
    daimyo_machine::validate::errors(&daimyo_machine::validate(def, &env))
        .into_iter()
        .chain(daimyo_machine::validate::host_gaps(def))
        .map(|error| {
            Condition::new(
                "Ready",
                "False",
                reason::INVALID_SPEC,
                format!("sessions.machine: {error}"),
            )
        })
        .collect()
}

/// Compiles `agent` against `bundle_contents` (§6.2, §6.3).
///
/// Pure aside from ConfigMap lookups. `bundle_contents` is the pinned bundle
/// version, `None` when it does not exist; an agent without a `config` ref
/// compiles against an empty bundle. `harness_images` maps each harness kind
/// to the server's built-in image; an agent's `harness.image` replaces it.
/// `Ok` is a ready revision; `Err` is the `Compiled`/`Ready` conditions that
/// explain why it is not, one per failure. A resolver error is reported as a
/// missing reference rather than panicking.
pub async fn compile_revision(
    agent: &AgentSpec,
    bundle_contents: Option<&Value>,
    schemas: &dyn SchemaResolver,
    harness_images: &HarnessImages,
    external_allowed_hosts: &[String],
) -> Result<CompiledRevision, Vec<Condition>> {
    let mut conditions = Vec::new();
    conditions.extend(validate_external_agent_grants(
        agent,
        external_allowed_hosts,
    ));
    if let Err(message) = agent.resources.validate() {
        conditions.push(Condition::new(
            "Ready",
            "False",
            reason::INVALID_SPEC,
            message,
        ));
    }
    if agent
        .sessions
        .as_ref()
        .is_some_and(|sessions| sessions.background_jobs)
    {
        if agent.harness.is_none() {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                "session background jobs require a supported harness adapter".to_owned(),
            ));
        } else if agent
            .harness
            .as_ref()
            .is_some_and(|harness| harness.image.is_some())
        {
            // A custom image may be an old or unrelated runtime: the shipped
            // adapter contract cannot be inferred from its harness kind.
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                "session background jobs require the server's built-in harness image; a custom harness image does not advertise the job contract".to_owned(),
            ));
        }
    }

    conditions.extend(validate_session_machine(agent));

    let image = match (&agent.image, &agent.harness) {
        (Some(_), Some(_)) => {
            conditions.push(not_ready(
                ConditionReason::HarnessAndImage,
                "image and harness are mutually exclusive".to_owned(),
            ));
            None
        }
        (None, None) => {
            conditions.push(not_ready(
                ConditionReason::ImageMissing,
                "set either image or harness".to_owned(),
            ));
            None
        }
        (Some(image), None) => Some(image.clone()),
        // A custom harness image runs in place of the server's built-in one,
        // which the kind therefore need not configure (§6.3).
        (None, Some(harness)) => match harness
            .image
            .clone()
            .or_else(|| harness_images.get(&harness.kind).cloned())
        {
            Some(image) => Some(image),
            None => {
                conditions.push(not_ready(
                    ConditionReason::HarnessImageMissing,
                    format!(
                        "this server has no image configured for harness {} and the agent pins none",
                        harness.kind
                    ),
                ));
                None
            }
        },
    };
    if let Some(image) = &image
        && !is_digest_image(image)
    {
        conditions.push(not_ready(
            ConditionReason::ImageNotDigest,
            format!("image {image:?} is not pinned to a sha256 digest"),
        ));
    }

    let contents = match (&agent.config, bundle_contents) {
        (None, _) => Value::Object(serde_json::Map::new()),
        (Some(_), Some(contents)) => contents.clone(),
        (Some(config), None) => {
            conditions.push(not_ready(
                ConditionReason::BundleVersionMissing,
                format!(
                    "config bundle {} version {} does not exist",
                    config.bundle, config.version
                ),
            ));
            return Err(conditions);
        }
    };

    let served = agent.served_operations();
    let mut seen = BTreeSet::new();
    for operation in &served {
        if !seen.insert(operation.name.as_str().to_owned()) {
            conditions.push(not_ready(
                ConditionReason::DuplicateOperation,
                format!("operation {} is declared more than once", operation.name),
            ));
        }
        if agent.harness.is_none() && operation.prompt_template.is_some() {
            conditions.push(not_ready(
                ConditionReason::PromptTemplateWithoutHarness,
                format!(
                    "operation {} sets promptTemplate, which only harness agents use",
                    operation.name
                ),
            ));
        }
        if agent.harness.is_none() && operation.harness.is_some() {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                format!(
                    "operation {} sets harness overrides, which only harness agents support",
                    operation.name
                ),
            ));
        }
    }

    if let Some(durability) = agent.durability
        && let Some(max) = durability.max_resumes
        && !(1..=10).contains(&max)
    {
        conditions.push(not_ready(
            ConditionReason::DurabilityInvalid,
            format!("durability.maxResumes {max} is outside 1–10 (§8.7)"),
        ));
    }

    // A memory mount names a store the org bucket must be able to hold: one
    // path segment under `memory/`, attached once, at most §17 of them (§11c.3).
    if agent.memory.len() > daimyo_types::memory::MAX_MOUNTS {
        conditions.push(not_ready(
            ConditionReason::MemoryLimit,
            format!(
                "an agent attaches at most {} memory stores",
                daimyo_types::memory::MAX_MOUNTS
            ),
        ));
    }
    let mut attached = BTreeSet::new();
    for mount in &agent.memory {
        if let Err(error) = daimyo_types::memory::validate_store(&mount.store) {
            conditions.push(not_ready(
                ConditionReason::MemoryStoreInvalid,
                format!("memory store {:?}: {error}", mount.store),
            ));
        }
        if !attached.insert(mount.store.clone()) {
            conditions.push(not_ready(
                ConditionReason::DuplicateMemoryStore,
                format!("memory store {} is attached more than once", mount.store),
            ));
        }
        // A store kept per caller is no longer a kind of mount (SPEC-0004):
        // a person's memory is a store of its own, attached by whoever
        // creates the session. Reading such a mount as a plain store would
        // put every caller in one directory, so the spec is refused.
        if mount.is_legacy_per_user() {
            conditions.push(not_ready(
                ConditionReason::MemoryMountInvalid,
                format!(
                    "memory store {}: scope perUser was removed; list only stores every \
                     session gets, and attach a person's store when the session is created",
                    mount.store
                ),
            ));
        }
        if mount
            .guidance()
            .is_some_and(|text| text.len() > daimyo_types::memory::MAX_INSTRUCTIONS_BYTES)
        {
            conditions.push(not_ready(
                ConditionReason::MemoryMountInvalid,
                format!(
                    "memory store {}: instructions are at most {} bytes",
                    mount.store,
                    daimyo_types::memory::MAX_INSTRUCTIONS_BYTES
                ),
            ));
        }
    }
    conditions.extend(validate_tunnel_grants(agent));

    if let Err(message) = validate_git_grants(&agent.grants, &[]) {
        conditions.push(not_ready(ConditionReason::GitGrantInvalid, message));
    }
    if let Err(message) = validate_grant_names(&agent.grants) {
        conditions.push(not_ready(ConditionReason::GrantNameReserved, message));
    }
    conditions.extend(validate_file_rules(agent));
    conditions.extend(validate_mounts(agent));
    for grant in &agent.grants {
        if let Some(kubernetes) = &grant.kubernetes
            && !valid_service_account(&kubernetes.service_account)
        {
            conditions.push(not_ready(
                ConditionReason::KubernetesGrantInvalid,
                format!(
                    "kubernetes grant {:?} serviceAccount must be a DNS subdomain",
                    grant.name
                ),
            ));
        }
    }

    let mut operations = Vec::with_capacity(served.len());
    for operation in &served {
        match compile_operation(operation, schemas).await {
            Ok(compiled) => operations.push(compiled),
            Err(failed) => conditions.extend(failed),
        }
    }

    let config_contents = match &agent.harness {
        None => contents,
        Some(harness) => {
            match harness::render(agent, harness, &operations, &contents, schemas).await {
                Ok(rendered) => rendered,
                Err(failed) => {
                    conditions.extend(failed);
                    Value::Null
                }
            }
        }
    };

    let Some(image) = image else {
        return Err(conditions);
    };
    if !conditions.is_empty() {
        return Err(conditions);
    }

    Ok(seal(CompiledRevision {
        requirements: agent.requirements.clone(),
        session_machine: agent
            .sessions
            .as_ref()
            .filter(|s| s.enabled)
            .and_then(|s| s.machine.clone()),
        trust: agent.trust,
        image,
        harness: agent.harness.as_ref().map(|harness| harness.kind),
        harness_image_custom: agent
            .harness
            .as_ref()
            .is_some_and(|harness| harness.image.is_some()),
        contract: agent.contract.clone(),
        operations,
        resources: agent.resources.clone(),
        grants: agent.grants.clone(),
        sandboxes: agent.sandboxes.clone(),
        calls: agent.calls.clone(),
        durability: agent.durability,
        memory: agent.memory.clone(),
        mounts: agent.mounts.clone(),
        git_author: agent.git.as_ref().and_then(|git| git.author.clone()),
        config: agent.config.clone(),
        config_contents,
        // One entry per enabled harness group (§9.4); image agents and a
        // harness agent with every group off carry none.
        tool_policies: agent
            .harness
            .as_ref()
            .map(|harness| harness.tools.policy_entries())
            .filter(|entries| !entries.is_empty()),
        content_hash: String::new(),
    }))
}

/// Refuses external agents' personal capabilities and non-allowlisted URL hosts.
pub fn validate_external_agent_grants(
    agent: &AgentSpec,
    allowed_hosts: &[String],
) -> Vec<Condition> {
    if agent.trust != daimyo_types::crd::AgentTrust::External {
        return Vec::new();
    }
    let mut failures = Vec::new();
    let mut deny = |grant: String| {
        failures.push(not_ready(
            ConditionReason::ExternalAgentGrantDenied,
            format!("external agent may not hold grant {grant}"),
        ))
    };
    for grant in &agent.grants {
        let kinds = [
            grant.model.is_some(),
            grant.http.is_some(),
            grant.mcp.is_some(),
            grant.git.is_some(),
            grant.s3.is_some(),
            grant.tunnel.is_some(),
            grant.kubernetes.is_some(),
        ];
        let allowed = kinds.iter().filter(|set| **set).count() == 1
            && (grant.model.is_some()
                || grant
                    .http
                    .as_ref()
                    .map(|http| &http.base_url)
                    .or_else(|| grant.mcp.as_ref().map(|mcp| &mcp.url))
                    .is_some_and(|url| {
                        url.host_str().is_some_and(|host| {
                            allowed_hosts.iter().any(|allowed| {
                                url::Host::parse(allowed)
                                    .ok()
                                    .is_some_and(|allowed| allowed.to_string() == host)
                            })
                        })
                    }));
        if !allowed {
            deny(grant.name.clone());
        }
    }
    for mount in &agent.memory {
        deny(format!("memory:{}", mount.store));
    }
    for mount in &agent.mounts {
        deny(format!("mounts:{}", mount.name));
    }
    for call in &agent.calls {
        deny(format!("calls:{call}"));
    }
    for sandbox in &agent.sandboxes {
        deny(format!("sandboxes:{sandbox}"));
    }
    failures
}

fn private_trust(trust: &daimyo_types::crd::AgentTrust) -> bool {
    *trust == daimyo_types::crd::AgentTrust::Private
}

/// Fills in `content_hash` from the canonical JSON of every other field.
fn seal(mut revision: CompiledRevision) -> CompiledRevision {
    revision.content_hash = String::new();
    revision.content_hash = content_hash(&hash_view(&revision));
    revision
}

/// The document whose canonical form is hashed: everything except the hash.
fn hash_view(revision: &CompiledRevision) -> Value {
    let mut value = serde_json::to_value(revision).expect("compiled revision is JSON");
    if let Value::Object(map) = &mut value {
        map.remove("contentHash");
    }
    value
}

/// SHA-256 hex of the canonical JSON of `value`.
///
/// Canonical means object keys sorted recursively and no insignificant
/// whitespace, so equal documents hash equal regardless of source order.
pub fn content_hash(value: &Value) -> String {
    let mut canonical = Vec::new();
    write_canonical(value, &mut canonical);
    hex::encode(Sha256::digest(&canonical))
}

/// Writes RFC 8785-style canonical JSON: sorted keys, compact separators.
fn write_canonical(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(number) => out.extend_from_slice(number.to_string().as_bytes()),
        Value::String(text) => {
            out.extend(serde_json::to_vec(text).expect("a string always serializes"));
        }
        Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push(b'{');
            for (index, key) in keys.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                out.extend(serde_json::to_vec(key).expect("a key always serializes"));
                out.push(b':');
                write_canonical(&map[*key], out);
            }
            out.push(b'}');
        }
    }
}

/// True when `image` is `name@sha256:<64 hex chars>`.
fn is_digest_image(image: &str) -> bool {
    let Some((_, digest)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

/// `skip_serializing_if` for the flags whose `false` is the norm.
fn is_false(value: &bool) -> bool {
    !*value
}

async fn compile_operation(
    operation: &OperationSpec,
    schemas: &dyn SchemaResolver,
) -> Result<CompiledOperation, Vec<Condition>> {
    let input =
        operation_schema(operation, "input", operation.input_schema.as_ref(), schemas).await;
    let output = operation_schema(
        operation,
        "output",
        operation.output_schema.as_ref(),
        schemas,
    )
    .await;
    match (input, output) {
        (Ok(input_schema), Ok(output_schema)) => Ok(CompiledOperation {
            name: operation.name.clone(),
            input_schema,
            output_schema,
            deadline: operation.deadline,
        }),
        (input, output) => Err([input.err(), output.err()].into_iter().flatten().collect()),
    }
}

/// Resolves one of an operation's schemas; an absent one is `SchemaMissing`.
async fn operation_schema(
    operation: &OperationSpec,
    which: &str,
    schema: Option<&SchemaRef>,
    schemas: &dyn SchemaResolver,
) -> Result<Value, Condition> {
    let Some(schema) = schema else {
        return Err(not_ready(
            ConditionReason::SchemaMissing,
            format!("operation {} declares no {which} schema", operation.name),
        ));
    };
    resolve_schema(&operation.name, which, schema, schemas).await
}

/// Resolves one schema ref and checks that it compiles as a JSON Schema.
async fn resolve_schema(
    operation: &OperationName,
    which: &str,
    schema: &SchemaRef,
    schemas: &dyn SchemaResolver,
) -> Result<Value, Condition> {
    let resolved = match schema {
        SchemaRef::Inline(value) => value.clone().into(),
        SchemaRef::Ref { r#ref } => {
            let Some((name, key)) = schema.config_map() else {
                return Err(not_ready(
                    ConditionReason::SchemaRefMissing,
                    format!(
                        "operation {operation} {which} schema ref {ref:?} is not configmap://<name>/<key>"
                    ),
                ));
            };
            match schemas.resolve(name, key).await {
                Ok(Some(value)) => value,
                Ok(None) => {
                    return Err(not_ready(
                        ConditionReason::SchemaRefMissing,
                        format!("operation {operation} {which} schema ref {ref} was not found"),
                    ));
                }
                Err(err) => {
                    return Err(not_ready(
                        ConditionReason::SchemaRefMissing,
                        format!("operation {operation} {which} schema ref {ref}: {err}"),
                    ));
                }
            }
        }
    };
    match jsonschema::validator_for(&resolved) {
        Ok(_) => Ok(resolved),
        Err(err) => Err(not_ready(
            ConditionReason::SchemaInvalid,
            format!("operation {operation} {which} schema is invalid: {err}"),
        )),
    }
}

/// A `Ready=False` condition with `reason`.
pub(crate) fn not_ready(reason: ConditionReason, message: String) -> Condition {
    Condition::new("Ready", "False", reason.as_str(), message)
}

/// Checks git pattern syntax and containment in the org's repository allowlist.
/// An empty allowlist permits every syntactically valid repository pattern.
pub fn validate_git_grants(grants: &[GrantSpec], allowed: &[String]) -> Result<(), String> {
    if grants.iter().all(|grant| grant.git.is_none()) {
        return Ok(());
    }
    let allowed = allowed
        .iter()
        .map(|pattern| {
            RepoPattern::parse(pattern)
                .map_err(|error| format!("org git.allowedRepos pattern {pattern:?}: {error}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    for grant in grants {
        let Some(git) = &grant.git else { continue };
        let pattern = git
            .validate()
            .map_err(|error| format!("git grant {:?}: {error}", grant.name))?;
        if !allowed.is_empty() && !allowed.iter().any(|scope| pattern.within(scope)) {
            return Err(format!(
                "git grant {:?} repo {:?} is outside org git.allowedRepos",
                grant.name, git.repo
            ));
        }
    }
    Ok(())
}

/// Checks Kubernetes ServiceAccount syntax and the org's explicit allowlist.
/// An absent org configuration is represented by an empty allowlist and denies all grants.
/// A revision carries at most one: the sidecar binds a single listener and keeps the last.
pub fn validate_kubernetes_grants(grants: &[GrantSpec], allowed: &[String]) -> Result<(), String> {
    let kubernetes: Vec<_> = grants
        .iter()
        .filter(|grant| grant.kubernetes.is_some())
        .collect();
    if kubernetes.len() > 1 {
        return Err(format!(
            "a revision carries at most one kubernetes grant, found {}",
            kubernetes.len()
        ));
    }
    for grant in grants {
        let Some(kubernetes) = &grant.kubernetes else {
            continue;
        };
        let name = &kubernetes.service_account;
        if !valid_service_account(name) {
            return Err(format!(
                "kubernetes grant {:?} serviceAccount {name:?} must be a DNS subdomain",
                grant.name,
            ));
        }
        if !allowed.contains(name) {
            return Err(format!(
                "kubernetes grant {:?} serviceAccount {name:?} is outside org kubernetes.serviceAccounts",
                grant.name,
            ));
        }
    }
    Ok(())
}

/// Refuses `mcp` grants named after the sidecar's built-in MCP servers.
///
/// Built-in routes take precedence over upstream grants, so the names in
/// [`daimyo_types::contract::BUILTIN_MCP_SERVER_NAMES`] would shadow a grant's
/// tools. Only `mcp` grants take an MCP-port path; other grant kinds may use
/// these names.
pub fn validate_grant_names(grants: &[GrantSpec]) -> Result<(), String> {
    for grant in grants {
        if grant.mcp.is_some()
            && daimyo_types::contract::BUILTIN_MCP_SERVER_NAMES.contains(&grant.name.as_str())
        {
            return Err(format!(
                "mcp grant {:?} is reserved for a sidecar built-in MCP server; rename the grant",
                grant.name,
            ));
        }
    }
    Ok(())
}

/// One `FileRuleInvalid` condition per broken file rule of the agent's `mcp`
/// grants (§9.6).
///
/// A rule must be well-formed ([`McpFileRule::validate`]), name an `http`
/// grant of the same agent as `via`, and name a tool the grant's `tools`
/// allowlist forwards when one is set: a rule for a tool the sidecar hides
/// could never apply. One tool takes at most one rule per direction, so a
/// call can never match two.
pub fn validate_file_rules(agent: &AgentSpec) -> Vec<Condition> {
    let http: BTreeSet<&str> = agent
        .grants
        .iter()
        .filter(|grant| grant.http.is_some())
        .map(|grant| grant.name.as_str())
        .collect();
    let mut conditions = Vec::new();
    let mut invalid = |grant: &str, message: String| {
        conditions.push(not_ready(
            ConditionReason::FileRuleInvalid,
            format!("mcp grant {grant:?} files: {message}"),
        ));
    };
    for grant in &agent.grants {
        let Some(mcp) = &grant.mcp else { continue };
        let mut uploads = BTreeSet::new();
        let mut downloads = BTreeSet::new();
        for rule in mcp.files.iter().flatten() {
            if let Err(message) = rule.validate() {
                invalid(&grant.name, message);
                continue;
            }
            if let Some(tools) = &mcp.tools
                && !tools
                    .iter()
                    .any(|entry| daimyo_types::tool_policy::glob_matches(entry.name(), &rule.tool))
            {
                invalid(
                    &grant.name,
                    format!("tool {:?} is not in the grant's tools", rule.tool),
                );
            }
            let directions = [
                (
                    rule.upload.as_ref().map(|upload| &upload.via),
                    &mut uploads,
                    "upload",
                ),
                (
                    rule.download.as_ref().map(|download| &download.via),
                    &mut downloads,
                    "download",
                ),
            ];
            for (via, seen, direction) in directions {
                let Some(via) = via else { continue };
                if !http.contains(via.as_str()) {
                    invalid(
                        &grant.name,
                        format!(
                            "tool {:?} {direction}: via {via:?} is not an http grant of this agent",
                            rule.tool
                        ),
                    );
                }
                if !seen.insert(rule.tool.as_str()) {
                    invalid(
                        &grant.name,
                        format!("tool {:?} has more than one {direction} rule", rule.tool),
                    );
                }
            }
        }
    }
    conditions
}

/// A `MountInvalid` condition when the agent's mounts do not validate
/// (§11c.4): a name that is no DNS label or repeats, a claim that is no
/// PersistentVolumeClaim name, a `subPath` that is not a plain relative
/// path, or more than §17 allows.
pub fn validate_mounts(agent: &AgentSpec) -> Vec<Condition> {
    match daimyo_types::mounts::validate_mounts(&agent.mounts) {
        Ok(()) => Vec::new(),
        Err(message) => vec![not_ready(ConditionReason::MountInvalid, message)],
    }
}

fn valid_service_account(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 253
        && name.split('.').all(|label| {
            !label.is_empty()
                && label
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
}

/// One `SecretOutsideOrg` condition per grant secret that is not a
/// normalized path under `org_prefix`, the org's `spec.secrets.openbaoPath`
/// (§7.5, §9.1). The broker refuses the same paths at mint.
pub fn validate_grant_secrets(agent: &AgentSpec, org_prefix: &str) -> Vec<Condition> {
    agent
        .grants
        .iter()
        .flat_map(|grant| {
            grant.secret_refs().filter_map(move |secret| {
                secret.check_in_org(org_prefix).err().map(|why| {
                    not_ready(
                        ConditionReason::SecretOutsideOrg,
                        format!("grant {}: {why}", grant.name),
                    )
                })
            })
        })
        .collect()
}

/// Validates tunnel grant declarations on `agent`.
///
/// Rejects URLs with invalid schemes (must be `wss`, or `ws` for loopback/in-cluster hosts),
/// empty `ports` allowlists, port 0, and reserved platform ports (15000-15009, 8080).
pub fn validate_tunnel_grants(agent: &AgentSpec) -> Vec<Condition> {
    let mut conditions = Vec::new();
    for grant in &agent.grants {
        let Some(tunnel) = &grant.tunnel else {
            continue;
        };
        let scheme_ok = match tunnel.url.scheme() {
            "wss" => true,
            "ws" => is_loopback_or_in_cluster(&tunnel.url),
            _ => false,
        };
        if !scheme_ok {
            conditions.push(not_ready(
                ConditionReason::TunnelInvalid,
                format!(
                    "grant {}: tunnel URL scheme must be wss (ws allowed only for loopback or in-cluster hosts), got {:?}",
                    grant.name,
                    tunnel.url.as_str(),
                ),
            ));
        }

        if let Some(ports) = &tunnel.ports {
            if ports.is_empty() {
                conditions.push(not_ready(
                    ConditionReason::TunnelInvalid,
                    format!(
                        "grant {}: tunnel ports allowlist must not be empty if present",
                        grant.name
                    ),
                ));
            }
            for &port in ports {
                if port == 0 {
                    conditions.push(not_ready(
                        ConditionReason::TunnelInvalid,
                        format!(
                            "grant {}: tunnel port {port} is invalid (must be 1–65535)",
                            grant.name
                        ),
                    ));
                } else if daimyo_types::contract::ports::is_reserved(port) {
                    conditions.push(not_ready(
                        ConditionReason::TunnelInvalid,
                        format!(
                            "grant {}: tunnel port {port} is reserved by the platform",
                            grant.name
                        ),
                    ));
                }
            }
        }
    }
    conditions
}

/// Whether `url` names this host or an in-cluster Service, the only places a
/// tunnel may run without TLS.
fn is_loopback_or_in_cluster(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(host)) => {
            host == "localhost" || host.ends_with(".svc") || host.ends_with(".cluster.local")
        }
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// The `Ready=False` condition of a `SandboxClass` the sandbox service must not
/// create from (S1, §17), or `None` when the class is ready.
///
/// A class is not ready when its image source is unusable: a fixed `image`
/// not pinned to a digest (`ImageNotDigest`), or both/neither of `image` and
/// `imageRepository` set, or an `imageRepository` that is not a repository
/// reference (`ImageRepositoryInvalid`); when `maxTtl` exceeds 24 h,
/// `resources.workspace` exceeds 20 GiB or `defaultTtl` exceeds `maxTtl`
/// (`LimitExceeded`); or when the workspace size is not a quantity, or a
/// resource request is malformed or above its limit (`InvalidSpec`). The
/// message names every failure; the reason is the first one's.
pub fn sandbox_class_not_ready(spec: &SandboxClassSpec) -> Option<Condition> {
    if let Err(error) = crate::egress::validate_class(spec) {
        return Some(Condition::new("Ready", "False", "InvalidEgress", error));
    }
    let mut failures: Vec<(&'static str, String)> = Vec::new();
    match (&spec.image, &spec.image_repository) {
        (Some(_), Some(_)) => failures.push((
            reason::IMAGE_REPOSITORY_INVALID,
            "both image and imageRepository are set; exactly one must be set".to_owned(),
        )),
        (None, None) => failures.push((
            reason::IMAGE_REPOSITORY_INVALID,
            "neither image nor imageRepository is set; exactly one must be set".to_owned(),
        )),
        (Some(_), None) => {
            if !spec.image_is_digest() {
                failures.push((
                    reason::IMAGE_NOT_DIGEST,
                    format!(
                        "image {:?} is not pinned to a sha256 digest",
                        spec.image.as_deref().unwrap_or_default()
                    ),
                ));
            }
        }
        (None, Some(repository)) => {
            if !daimyo_types::crd::is_class_image_repository(repository) {
                failures.push((
                    reason::IMAGE_REPOSITORY_INVALID,
                    format!(
                        "imageRepository {repository:?} is not a repository reference or a prefix ending in / (no tag or digest)"
                    ),
                ));
            }
        }
    }
    let max_ttl = spec.max_ttl.as_secs();
    if max_ttl > SANDBOX_TTL_MAX_SECS {
        failures.push((
            reason::LIMIT_EXCEEDED,
            format!("maxTtl is {max_ttl}s; the maximum is {SANDBOX_TTL_MAX_SECS}s (24h)"),
        ));
    }
    let default_ttl = spec.default_ttl.as_secs();
    if default_ttl > max_ttl {
        failures.push((
            reason::LIMIT_EXCEEDED,
            format!("defaultTtl ({default_ttl}s) exceeds maxTtl ({max_ttl}s)"),
        ));
    }
    let workspace = &spec.resources.workspace;
    match quantity::value(workspace) {
        None => failures.push((
            reason::INVALID_SPEC,
            format!("resources.workspace {workspace:?} is not a Kubernetes quantity"),
        )),
        Some(bytes) if bytes > WORKSPACE_MAX_BYTES as f64 => failures.push((
            reason::LIMIT_EXCEEDED,
            format!("resources.workspace {workspace} exceeds the 20Gi maximum"),
        )),
        Some(_) => {}
    }
    if let Err(message) = spec.resources.validate() {
        failures.push((reason::INVALID_SPEC, message));
    }
    for (name, value) in &spec.env {
        if !is_valid_env_name(name) {
            failures.push((
                reason::INVALID_SPEC,
                format!("env name {name:?} must match [A-Za-z_][A-Za-z0-9_]*"),
            ));
        }
        if value.contains('\0') {
            failures.push((
                reason::INVALID_SPEC,
                format!("env {name:?} value must not contain NUL bytes"),
            ));
        }
    }
    if let Some(runtime_class) = &spec.runtime_class_name {
        let valid = !runtime_class.is_empty()
            && runtime_class.len() <= 253
            && runtime_class.split('.').all(|label| {
                !label.is_empty()
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            });
        if !valid {
            failures.push((
                reason::INVALID_SPEC,
                format!("runtimeClassName {runtime_class:?} is not a DNS subdomain"),
            ));
        }
    }
    if let Some(swarm) = &spec.swarm {
        for problem in swarm.problems() {
            failures.push((reason::INVALID_SPEC, problem));
        }
    }
    let reason = failures.first()?.0;
    let message = failures
        .into_iter()
        .map(|(_, message)| message)
        .collect::<Vec<_>>()
        .join("; ");
    Some(Condition::new("Ready", "False", reason, message))
}

fn is_valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::crd::{
        ConfigMapKey, ConfigRef, HarnessSpec, HarnessTools, ModelGrant, PromptSource,
        ResourceRequests, Resources,
    };
    use daimyo_types::ids::{OperationName, ProjectName};
    use serde_json::json;

    const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn schema() -> Value {
        json!({"type": "object"})
    }

    #[test]
    fn kubernetes_grants_require_an_explicit_allowlist() {
        let grant: GrantSpec = serde_json::from_value(json!({
            "name": "cluster", "kubernetes": {"serviceAccount": "dev"}
        }))
        .unwrap();
        assert!(validate_kubernetes_grants(&[], &[]).is_ok());
        assert!(validate_kubernetes_grants(std::slice::from_ref(&grant), &[]).is_err());
        assert!(
            validate_kubernetes_grants(std::slice::from_ref(&grant), &["other".into()]).is_err()
        );
        assert!(validate_kubernetes_grants(&[grant.clone(), grant], &["dev".into()]).is_err());
    }

    #[test]
    fn kubernetes_service_account_must_be_a_dns_subdomain() {
        for name in ["dev", "dev.reader", "a-1", "1"] {
            let grant = serde_json::from_value(json!({
                "name": "cluster", "kubernetes": {"serviceAccount": name}
            }))
            .unwrap();
            assert!(
                validate_kubernetes_grants(&[grant], &[name.into()]).is_ok(),
                "{name}"
            );
        }
        for name in [
            "",
            "Dev",
            "a_b",
            ".dev",
            "dev.",
            "dev..reader",
            "-dev",
            "dev-",
            "dev/reader",
            &"a".repeat(254),
        ] {
            let grant = serde_json::from_value(json!({
                "name": "cluster", "kubernetes": {"serviceAccount": name}
            }))
            .unwrap();
            assert!(
                validate_kubernetes_grants(&[grant], &[name.into()]).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn malformed_git_allowlist_only_blocks_git_grants() {
        let allowed = vec!["so/*/project".to_owned()];
        assert!(validate_git_grants(&[], &allowed).is_ok());
        let model: GrantSpec = serde_json::from_value(json!({
            "name": "model",
            "model": {"models": ["example/model"], "budgetUsd": 1.0}
        }))
        .unwrap();
        assert!(validate_git_grants(&[model], &allowed).is_ok());
        let git: GrantSpec = serde_json::from_value(json!({
            "name": "source",
            "git": {"repo": "so/project", "access": "read"}
        }))
        .unwrap();
        assert!(validate_git_grants(&[git], &allowed).is_err());
    }

    #[test]
    fn reserved_mcp_grant_names_are_refused() {
        assert!(validate_grant_names(&[]).is_ok());
        let mcp = |name: &str| -> GrantSpec {
            serde_json::from_value(json!({
                "name": name,
                "mcp": {"url": "http://control.daimyo-system.svc.cluster.local/mcp"}
            }))
            .unwrap()
        };
        let message = validate_grant_names(&[mcp(daimyo_types::contract::BUILTIN_MCP_SERVER)])
            .expect_err("the built-in server's name is reserved");
        assert!(message.contains("reserved"), "{message}");
        let message = validate_grant_names(&[mcp("agents")])
            .expect_err("the agents server's name is reserved");
        assert!(message.contains("reserved"), "{message}");
        assert!(validate_grant_names(&[mcp("control")]).is_ok());
        // Only the `mcp` port takes `/<name>/mcp`: the same name on another
        // grant kind is not shadowed and stays valid.
        let api: GrantSpec = serde_json::from_value(json!({
            "name": daimyo_types::contract::BUILTIN_MCP_SERVER,
            "daimyo_api": {"url": "http://127.0.0.1:15003/"}
        }))
        .unwrap();
        assert!(validate_grant_names(&[api]).is_ok());
    }

    fn no_harness_images() -> HarnessImages {
        HarnessImages::new()
    }

    fn harness_images() -> HarnessImages {
        HarnessImages::from([(
            HarnessKind::ClaudeCode,
            format!("registry.example/daimyo-harness-claude-code@{DIGEST}"),
        )])
    }

    fn agent(image: &str) -> AgentSpec {
        AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: ProjectName::new("marrow").unwrap(),
            description: None,
            contract: "v1".to_owned(),
            image: Some(image.to_owned()),
            harness: None,
            resources: Resources {
                cpu: "1".to_owned(),
                memory: "2Gi".to_owned(),
                workspace: "4Gi".to_owned(),
                requests: None,
            },
            operations: vec![OperationSpec {
                name: OperationName::new("say").unwrap(),
                input_schema: Some(SchemaRef::Inline(schema().into())),
                output_schema: Some(SchemaRef::Inline(schema().into())),
                deadline: Some(Duration::parse("45m").unwrap()),
                prompt_template: None,
                harness: None,
            }],
            config: Some(ConfigRef {
                bundle: "marrow".to_owned(),
                version: 1,
            }),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            triggers: Vec::new(),
            schedules: Vec::new(),
            endpoints: BTreeMap::new(),
            sessions: None,
            durability: None,
            memory: Vec::new(),
            mounts: Vec::new(),
            git: None,
        }
    }

    /// The §6.3 researcher: claude-code, no declared operations, one model grant.
    fn harness_agent() -> AgentSpec {
        let mut spec = agent("unused");
        spec.image = None;
        spec.operations.clear();
        spec.config = None;
        spec.harness = Some(HarnessSpec {
            kind: HarnessKind::ClaudeCode,
            image: None,
            model: "moira/strong".to_owned(),
            system_prompt: Some(PromptSource::Inline(
                "You research topics and write cited reports.".to_owned(),
            )),
            system_prompt_mode: Default::default(),
            timezone: None,
            skills: Vec::new(),
            agents: Vec::new(),
            tools: HarnessTools {
                bash: daimyo_types::tool_policy::HarnessTool::Toggle(true),
                files: daimyo_types::tool_policy::HarnessTool::Toggle(true),
                web: daimyo_types::tool_policy::HarnessTool::Toggle(true),
                ..HarnessTools::default()
            },
            max_turns: Some(200),
            child_max_turns: None,
            answer_repair_attempts: None,
            max_identical_failures: None,
            temperature: None,
            reasoning_effort: None,
            plan: None,
            models: Default::default(),
            fallback_models: Vec::new(),
        });
        spec.grants = vec![GrantSpec {
            name: "models".to_owned(),
            model: Some(ModelGrant {
                models: vec!["moira/strong".to_owned()],
                budget_usd: Some(5.0),
                gateway: false,
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }];
        spec
    }

    async fn compile(agent: &AgentSpec) -> Result<CompiledRevision, Vec<Condition>> {
        compile_revision(
            agent,
            Some(&json!({})),
            &InMemorySchemas::new(),
            &harness_images(),
            &[],
        )
        .await
    }

    fn has_reason(failure: &[Condition], reason: &str) -> bool {
        failure
            .iter()
            .any(|condition| condition.reason == reason && condition.status == "False")
    }

    #[tokio::test]
    async fn tag_only_image_is_not_ready() {
        let failure = compile_revision(
            &agent("registry.example/marrow:latest"),
            Some(&json!({"prompt": "hi"})),
            &InMemorySchemas::new(),
            &no_harness_images(),
            &[],
        )
        .await
        .expect_err("tag image");
        assert!(
            has_reason(&failure, reason::IMAGE_NOT_DIGEST),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn bad_schema_is_schema_invalid() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].input_schema = Some(SchemaRef::Inline(json!({"type": "nope"}).into()));
        let failure = compile(&agent).await.expect_err("bad schema");
        assert!(has_reason(&failure, reason::SCHEMA_INVALID), "{failure:?}");
    }

    #[tokio::test]
    async fn image_agent_without_schemas_is_schema_missing() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].output_schema = None;
        let failure = compile(&agent).await.expect_err("missing schema");
        assert!(has_reason(&failure, reason::SCHEMA_MISSING), "{failure:?}");
    }

    /// A request above its limit keeps the revision out of `Ready` with
    /// `InvalidSpec` (§6.1), naming the field.
    #[tokio::test]
    async fn a_resource_request_above_its_limit_is_invalid_spec() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.resources.requests = Some(ResourceRequests {
            cpu: Some("2".to_owned()),
            memory: Some("1Gi".to_owned()),
        });
        let failure = compile(&agent).await.expect_err("request above limit");
        let refused: Vec<&Condition> = failure
            .iter()
            .filter(|condition| condition.reason == reason::INVALID_SPEC)
            .collect();
        assert_eq!(refused.len(), 1, "{failure:?}");
        assert_eq!(refused[0].r#type, "Ready");
        assert_eq!(refused[0].status, "False");
        assert!(
            refused[0]
                .message
                .contains("resources.requests.cpu 2 exceeds resources.cpu 1"),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn same_inputs_hash_the_same() {
        let agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        let contents = json!({"prompt": "hi", "n": 1});
        let images = no_harness_images();
        let first = compile_revision(
            &agent,
            Some(&contents),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap();
        let second = compile_revision(
            &agent,
            Some(&contents),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(first.content_hash, second.content_hash);
        assert_eq!(first.content_hash.len(), 64);
    }

    #[tokio::test]
    async fn image_revision_document_keeps_its_pre_harness_shape() {
        // Image agents' revision documents must hash as before harness
        // agents existed, or every stored revision would recompile.
        let compiled = compile(&agent(&format!("registry.example/marrow@{DIGEST}")))
            .await
            .unwrap();
        let document = serde_json::to_value(&compiled).unwrap();
        assert!(document.get("harness").is_none());
        assert_eq!(
            document["config"],
            json!({"bundle": "marrow", "version": 1})
        );
        assert_eq!(compiled.config_version(), 1);
    }

    #[tokio::test]
    async fn key_order_does_not_change_the_hash() {
        let agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        let images = no_harness_images();
        let first = compile_revision(
            &agent,
            Some(&json!({"b": 1, "a": {"d": 1, "c": 2}})),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap();
        let second = compile_revision(
            &agent,
            Some(&json!({"a": {"c": 2, "d": 1}, "b": 1})),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(first.content_hash, second.content_hash);
    }

    #[tokio::test]
    async fn missing_bundle_version_is_reported() {
        let failure = compile_revision(
            &agent(&format!("registry.example/marrow@{DIGEST}")),
            None,
            &InMemorySchemas::new(),
            &no_harness_images(),
            &[],
        )
        .await
        .expect_err("missing bundle");
        assert!(
            has_reason(&failure, reason::BUNDLE_VERSION_MISSING),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn duplicate_operation_is_reported() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations.push(agent.operations[0].clone());
        let failure = compile(&agent).await.expect_err("duplicate");
        assert!(
            has_reason(&failure, reason::DUPLICATE_OPERATION),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn missing_configmap_ref_is_schema_ref_missing() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].input_schema = Some(SchemaRef::Ref {
            r#ref: "configmap://schemas/say.input.json".to_owned(),
        });
        let failure = compile(&agent).await.expect_err("missing ref");
        assert!(
            has_reason(&failure, reason::SCHEMA_REF_MISSING),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn configmap_ref_is_resolved_inline() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].input_schema = Some(SchemaRef::Ref {
            r#ref: "configmap://schemas/say.input.json".to_owned(),
        });
        let mut schemas = InMemorySchemas::new();
        schemas.insert("schemas", "say.input.json", schema());
        let compiled = compile_revision(
            &agent,
            Some(&json!({})),
            &schemas,
            &no_harness_images(),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(compiled.operations[0].input_schema, schema());
    }

    #[tokio::test]
    async fn harness_agent_compiles_onto_the_pinned_harness_image() {
        let compiled = compile(&harness_agent()).await.expect("harness compiles");
        assert_eq!(
            compiled.image,
            format!("registry.example/daimyo-harness-claude-code@{DIGEST}")
        );
        assert_eq!(compiled.harness, Some(HarnessKind::ClaudeCode));
        assert_eq!(compiled.config, None);
        assert_eq!(compiled.config_version(), 0);
        assert_eq!(compiled.operations.len(), 1, "the default ask operation");
        assert_eq!(compiled.operations[0].name.as_str(), "ask");
        assert_eq!(
            compiled.operations[0].input_schema,
            HarnessSpec::ask_input_schema()
        );
        assert_eq!(
            compiled.operations[0].output_schema,
            HarnessSpec::text_output_schema()
        );
        let harness = &compiled.config_contents["harness"];
        assert_eq!(harness["kind"], "claude-code");
        assert_eq!(harness["model"], "moira/strong");
        assert_eq!(
            harness["systemPrompt"],
            "You research topics and write cited reports."
        );
        assert_eq!(
            harness["tools"],
            json!({"bash": true, "files": true, "web": true})
        );
        assert_eq!(harness["maxTurns"], 200);
        assert_eq!(harness["operations"][0]["name"], "ask");
        assert_eq!(harness["operations"][0]["structured"], false);
    }

    #[tokio::test]
    async fn background_jobs_refuse_a_custom_harness_image() {
        let mut spec = harness_agent();
        spec.harness.as_mut().unwrap().image = Some(format!("registry.example/ivy@{DIGEST}"));
        spec.sessions = Some(daimyo_types::crd::SessionsSpec {
            enabled: true,
            idle_ttl: None,
            max_lifetime: None,
            background_jobs: true,
            budget_usd: Some(5.0),
            machine: None,
        });
        let failure = compile(&spec)
            .await
            .expect_err("a custom image cannot claim the shipped job contract");
        assert!(has_reason(&failure, reason::HARNESS_UNSUPPORTED));
        // The same spec on the built-in image compiles.
        spec.harness.as_mut().unwrap().image = None;
        compile(&spec).await.expect("built-in harness compiles");
    }

    #[tokio::test]
    async fn a_session_machine_is_validated_at_admission() {
        let mut spec = harness_agent();
        let op = "ask";
        let machine = |body: serde_json::Value| {
            Some(daimyo_types::crd::SessionsSpec {
                enabled: true,
                machine: Some(serde_json::from_value(body).unwrap()),
                ..Default::default()
            })
        };
        spec.sessions = machine(json!({
            "initial": "a",
            "states": {
                "a": {"operation": "nope", "on": [{"event": {"kind": "message"}, "to": "ghost"}]},
                "orphan": {"terminal": true}
            }
        }));
        let failure = compile(&spec)
            .await
            .expect_err("an undeclared operation and target keep it from going ready");
        let messages: Vec<&str> = failure.iter().map(|c| c.message.as_str()).collect();
        assert!(has_reason(&failure, reason::INVALID_SPEC));
        assert!(
            messages
                .iter()
                .any(|m| m.starts_with("sessions.machine: ") && m.contains("ghost")),
            "{messages:?}"
        );
        assert!(messages.iter().any(|m| m.contains("nope")), "{messages:?}");
        // The same shape over declared names compiles.
        spec.sessions = machine(json!({
            "initial": "a",
            "states": {
                "a": {"operation": op, "on": [{"event": {"kind": "message"}, "to": "done"}]},
                "done": {"terminal": true}
            }
        }));
        compile(&spec).await.expect("a valid machine compiles");
    }

    #[tokio::test]
    async fn a_pinned_harness_image_replaces_the_servers_image() {
        let mut spec = harness_agent();
        let image = format!("registry.example/ivy@{DIGEST}");
        spec.harness.as_mut().unwrap().image = Some(image.clone());
        // No `[harness.images]` entry is needed: the agent supplies the image.
        let compiled = compile_revision(
            &spec,
            Some(&json!({})),
            &InMemorySchemas::new(),
            &no_harness_images(),
            &[],
        )
        .await
        .expect("a custom harness image compiles without a configured one");
        assert_eq!(compiled.image, image);
        assert!(compiled.harness_image_custom);
        assert_eq!(compiled.harness, Some(HarnessKind::ClaudeCode));
        // The runner's config is the built-in rendering, unchanged.
        let harness = &compiled.config_contents["harness"];
        assert_eq!(harness["kind"], "claude-code");
        assert_eq!(harness["model"], "moira/strong");
        assert!(harness.get("image").is_none());
    }

    #[tokio::test]
    async fn a_tag_only_harness_image_is_not_ready() {
        let mut spec = harness_agent();
        spec.harness.as_mut().unwrap().image = Some("registry.example/ivy:latest".to_owned());
        let failure = compile(&spec).await.expect_err("tag harness image");
        assert!(
            has_reason(&failure, reason::IMAGE_NOT_DIGEST),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn changing_the_system_prompt_changes_the_hash() {
        let first = compile(&harness_agent()).await.unwrap();
        let mut changed = harness_agent();
        changed.harness.as_mut().unwrap().system_prompt =
            Some(PromptSource::Inline("You write haiku.".to_owned()));
        let second = compile(&changed).await.unwrap();
        assert_ne!(first.content_hash, second.content_hash);
        assert_eq!(first.image, second.image);
    }

    #[tokio::test]
    async fn changing_the_harness_image_changes_the_hash() {
        let first = compile(&harness_agent()).await.unwrap();
        let other = HarnessImages::from([(
            HarnessKind::ClaudeCode,
            format!(
                "registry.example/daimyo-harness-claude-code@sha256:{}",
                "f".repeat(64)
            ),
        )]);
        let second = compile_revision(
            &harness_agent(),
            Some(&json!({})),
            &InMemorySchemas::new(),
            &other,
            &[],
        )
        .await
        .unwrap();
        assert_ne!(first.content_hash, second.content_hash);
    }

    #[tokio::test]
    async fn image_and_harness_is_harness_and_image() {
        let mut spec = harness_agent();
        spec.image = Some(format!("registry.example/marrow@{DIGEST}"));
        let failure = compile(&spec).await.expect_err("both set");
        assert!(
            has_reason(&failure, reason::HARNESS_AND_IMAGE),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn neither_image_nor_harness_is_image_missing() {
        let mut spec = harness_agent();
        spec.harness = None;
        let failure = compile(&spec).await.expect_err("neither set");
        assert!(has_reason(&failure, reason::IMAGE_MISSING), "{failure:?}");
    }

    #[tokio::test]
    async fn unconfigured_harness_kind_is_harness_image_missing() {
        let mut spec = harness_agent();
        spec.harness.as_mut().unwrap().kind = HarnessKind::Omp;
        let failure = compile(&spec).await.expect_err("no omp image");
        assert!(
            has_reason(&failure, reason::HARNESS_IMAGE_MISSING),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn ungranted_harness_model_is_reported() {
        let mut spec = harness_agent();
        spec.harness.as_mut().unwrap().model = "opus".to_owned();
        let failure = compile(&spec).await.expect_err("model not granted");
        assert!(
            has_reason(&failure, reason::HARNESS_MODEL_NOT_GRANTED),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn system_prompt_resolves_from_a_configmap() {
        let mut spec = harness_agent();
        spec.harness.as_mut().unwrap().system_prompt =
            Some(PromptSource::ConfigMap(ConfigMapKey {
                config_map: "researcher".to_owned(),
                key: "prompt.md".to_owned(),
            }));
        let failure = compile(&spec).await.expect_err("configmap missing");
        assert!(
            has_reason(&failure, reason::PROMPT_REF_MISSING),
            "{failure:?}"
        );

        let mut maps = InMemorySchemas::new();
        maps.insert_text("researcher", "prompt.md", "Cite every claim.");
        let compiled = compile_revision(&spec, Some(&json!({})), &maps, &harness_images(), &[])
            .await
            .unwrap();
        assert_eq!(
            compiled.config_contents["harness"]["systemPrompt"],
            "Cite every claim."
        );
    }

    /// A ConfigMap source the server may not read, as `org-*` was before the
    /// chart granted `get configmaps` there (D-11).
    struct ForbiddenConfigMaps;

    #[async_trait]
    impl SchemaResolver for ForbiddenConfigMaps {
        async fn resolve_text(
            &self,
            name: &str,
            key: &str,
        ) -> Result<Option<String>, SchemaResolveError> {
            let status = kube::core::Status::failure(
                &format!(
                    "configmaps \"{name}\" is forbidden: User \"system:serviceaccount:daimyo-system:daimyo-server\" \
                     cannot get resource \"configmaps\" in API group \"\" in the namespace \"org-qa\""
                ),
                "Forbidden",
            )
            .with_code(403);
            Err(SchemaResolveError::Kube {
                name: name.to_owned(),
                key: key.to_owned(),
                namespace: "org-qa".to_owned(),
                source: kube::Error::Api(status.boxed()),
            })
        }
    }

    fn prompt_ref_message(failure: &[Condition]) -> &str {
        failure
            .iter()
            .find(|condition| condition.reason == reason::PROMPT_REF_MISSING)
            .map(|condition| condition.message.as_str())
            .unwrap_or_else(|| panic!("no PromptRefMissing in {failure:?}"))
    }

    #[tokio::test]
    async fn unreadable_or_missing_prompt_configmap_is_one_clean_sentence() {
        let mut spec = harness_agent();
        spec.harness.as_mut().unwrap().system_prompt =
            Some(PromptSource::ConfigMap(ConfigMapKey {
                config_map: "d-no-such-cm".to_owned(),
                key: "prompt.md".to_owned(),
            }));
        let missing = compile(&spec).await.expect_err("configmap missing");
        assert_eq!(
            prompt_ref_message(&missing),
            "system prompt configmap d-no-such-cm/prompt.md was not found"
        );
        let forbidden = compile_revision(
            &spec,
            Some(&json!({})),
            &ForbiddenConfigMaps,
            &harness_images(),
            &[],
        )
        .await
        .expect_err("configmap forbidden");
        assert_eq!(
            prompt_ref_message(&forbidden),
            "system prompt configmap d-no-such-cm/prompt.md could not be read: \
             org qa has no config-namespace RBAC; add it to orgs[] (daimyo-server may not read ConfigMaps in org-qa: 403 Forbidden)"
        );
    }

    #[tokio::test]
    async fn system_prompt_mode_replace_and_timezone_compile_and_validate() {
        let mut spec = harness_agent();
        let harness = spec.harness.as_mut().unwrap();
        harness.kind = HarnessKind::Omp;
        harness.image = Some(format!("registry.example/daimyo-harness-omp@{DIGEST}"));
        harness.system_prompt_mode = daimyo_types::crd::SystemPromptMode::Replace;
        harness.timezone = Some("America/Toronto".to_owned());
        let compiled = compile(&spec)
            .await
            .expect("omp replace + valid timezone compiles");
        let rendered = &compiled.config_contents["harness"];
        assert_eq!(rendered["systemPromptMode"], "replace");
        assert_eq!(rendered["timezone"], "America/Toronto");

        // Strands also compiles with systemPromptMode: replace and timezone.
        let mut strands = spec.clone();
        strands.harness.as_mut().unwrap().kind = HarnessKind::Strands;
        strands.harness.as_mut().unwrap().image =
            Some(format!("registry.example/daimyo-harness-strands@{DIGEST}"));
        let strands_compiled = compile(&strands).await.expect("strands compiles");
        assert_eq!(strands_compiled.harness, Some(HarnessKind::Strands));
        assert_eq!(
            strands_compiled.config_contents["harness"]["kind"],
            "strands"
        );
        assert_eq!(
            strands_compiled.config_contents["harness"]["systemPromptMode"],
            "replace"
        );

        // Non-omp/strands harnesses reject replace mode.
        let mut claude = spec.clone();
        claude.harness.as_mut().unwrap().kind = HarnessKind::ClaudeCode;
        claude.harness.as_mut().unwrap().image = None;
        let err = compile(&claude)
            .await
            .expect_err("claude-code rejects replace");
        assert!(
            err.iter()
                .any(|c| c.message.contains("systemPromptMode: replace"))
        );

        // Replace mode requires systemPrompt.
        let mut no_prompt = spec.clone();
        no_prompt.harness.as_mut().unwrap().system_prompt = None;
        let err = compile(&no_prompt)
            .await
            .expect_err("replace requires systemPrompt");
        assert!(
            err.iter()
                .any(|c| c.message.contains("requires harness.systemPrompt"))
        );

        // Invalid IANA timezone is rejected.
        let mut bad_tz = spec;
        bad_tz.harness.as_mut().unwrap().timezone = Some("Not/AZone".to_owned());
        let err = compile(&bad_tz)
            .await
            .expect_err("invalid timezone rejected");
        assert!(
            err.iter()
                .any(|c| c.message.contains("not an IANA timezone"))
        );
    }

    #[tokio::test]
    async fn skills_come_from_the_pinned_bundle() {
        let mut spec = harness_agent();
        spec.config = Some(ConfigRef {
            bundle: "researcher".to_owned(),
            version: 2,
        });
        spec.harness.as_mut().unwrap().skills = vec!["deep-research".to_owned()];
        let bundle = json!({"files": {
            "skills/deep-research/SKILL.md": "---\nname: deep-research\n---\nSearch widely.",
        }});
        let compiled = compile_revision(
            &spec,
            Some(&bundle),
            &InMemorySchemas::new(),
            &harness_images(),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            compiled.config_contents["harness"]["skills"]["deep-research"]["SKILL.md"],
            "---\nname: deep-research\n---\nSearch widely."
        );
        assert_eq!(compiled.config_version(), 2);

        let failure = compile_revision(
            &spec,
            Some(&json!({})),
            &InMemorySchemas::new(),
            &harness_images(),
            &[],
        )
        .await
        .expect_err("skill missing");
        assert!(has_reason(&failure, reason::SKILL_INVALID), "{failure:?}");
    }

    #[tokio::test]
    async fn omp_agent_definitions_come_from_the_pinned_bundle() {
        let omp_images = HarnessImages::from([(
            HarnessKind::Omp,
            format!("registry.example/daimyo-harness-omp@{DIGEST}"),
        )]);
        let mut spec = harness_agent();
        spec.config = Some(ConfigRef {
            bundle: "researcher".to_owned(),
            version: 2,
        });
        let harness = spec.harness.as_mut().unwrap();
        harness.kind = HarnessKind::Omp;
        harness.agents = vec!["scout".to_owned()];
        let text = "---\nname: scout\ndescription: runs code\n---\nUse bash.";
        let bundle = json!({"files": {"agents/scout.md": text}});
        let compiled = compile_revision(
            &spec,
            Some(&bundle),
            &InMemorySchemas::new(),
            &omp_images,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            compiled.config_contents["harness"]["agents"],
            json!({"scout": text})
        );

        // The definition is part of the content hash: editing it is a new revision.
        let edited = json!({"files": {"agents/scout.md": "changed"}});
        let changed = compile_revision(
            &spec,
            Some(&edited),
            &InMemorySchemas::new(),
            &omp_images,
            &[],
        )
        .await
        .unwrap();
        assert_ne!(compiled.content_hash, changed.content_hash);

        // A missing file names the path it looked for.
        let failure = compile_revision(
            &spec,
            Some(&json!({})),
            &InMemorySchemas::new(),
            &omp_images,
            &[],
        )
        .await
        .expect_err("agent definition missing");
        assert!(
            has_reason(&failure, reason::AGENT_DEFINITION_INVALID),
            "{failure:?}"
        );
        assert!(
            failure
                .iter()
                .any(|condition| condition.message.contains("agents/scout.md")),
            "{failure:?}"
        );

        // Without a pinned bundle the reason says so.
        spec.config = None;
        let failure = compile_revision(&spec, None, &InMemorySchemas::new(), &omp_images, &[])
            .await
            .expect_err("agents without a bundle");
        assert!(
            has_reason(&failure, reason::AGENT_DEFINITION_INVALID),
            "{failure:?}"
        );
        assert!(
            failure
                .iter()
                .any(|condition| condition.message.contains("spec.config")),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn agent_definitions_are_refused_for_other_harness_kinds() {
        let mut spec = harness_agent();
        spec.config = Some(ConfigRef {
            bundle: "researcher".to_owned(),
            version: 1,
        });
        spec.harness.as_mut().unwrap().agents = vec!["scout".to_owned()];
        let bundle = json!({"files": {"agents/scout.md": "---\nname: scout\n---\nx"}});
        let failure = compile_revision(
            &spec,
            Some(&bundle),
            &InMemorySchemas::new(),
            &harness_images(),
            &[],
        )
        .await
        .expect_err("claude-code has no agent definitions");
        assert!(
            has_reason(&failure, reason::HARNESS_UNSUPPORTED),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn declared_harness_operations_carry_templates_and_schemas() {
        let mut spec = harness_agent();
        spec.operations = serde_json::from_value(json!([
            { "name": "ask" },
            {
                "name": "triage",
                "promptTemplate": "'Triage issue ' + input.url",
                "outputSchema": {
                    "type": "object",
                    "required": ["severity"],
                    "properties": { "severity": { "type": "string" } }
                },
                "deadline": "10m"
            }
        ]))
        .unwrap();
        let compiled = compile(&spec).await.unwrap();
        let triage = &compiled.operations[1];
        assert_eq!(triage.input_schema, json!({"type": "object"}));
        assert_eq!(triage.output_schema["required"], json!(["severity"]));
        let rendered = &compiled.config_contents["harness"]["operations"][1];
        assert_eq!(rendered["promptTemplate"], "'Triage issue ' + input.url");
        assert_eq!(rendered["structured"], true);
        assert_eq!(
            compiled.config_contents["harness"]["operations"][0]["structured"],
            false
        );
    }

    #[tokio::test]
    async fn prompt_template_on_an_image_agent_is_rejected() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].prompt_template = Some("input.text".to_owned());
        let failure = compile(&agent).await.expect_err("template on image agent");
        assert!(
            has_reason(&failure, reason::PROMPT_TEMPLATE_WITHOUT_HARNESS),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn researcher_example_compiles_onto_the_claude_code_image() {
        let manifest: Value =
            serde_yaml::from_str(include_str!("../../../deploy/examples/researcher.yaml")).unwrap();
        let example: daimyo_types::crd::Agent = serde_json::from_value(manifest).unwrap();
        let compiled = compile(&example.spec).await.expect("the example compiles");
        assert_eq!(compiled.harness, Some(HarnessKind::ClaudeCode));
        assert_eq!(compiled.operations[0].name.as_str(), "ask");
        assert_eq!(compiled.operations[0].deadline.unwrap().as_secs(), 7200);
        let harness = &compiled.config_contents["harness"];
        assert_eq!(harness["model"], "moira/strong");
        assert_eq!(
            harness["tools"],
            json!({"bash": true, "files": true, "web": false})
        );
        let mcp = compiled
            .grants
            .iter()
            .find_map(|grant| grant.mcp.as_ref())
            .expect("the web mcp grant");
        assert_eq!(
            mcp.tools.as_deref(),
            Some(
                &[
                    daimyo_types::tool_policy::McpTool::Plain("search".to_owned()),
                    daimyo_types::tool_policy::McpTool::Plain("fetch".to_owned())
                ][..]
            )
        );
        assert_eq!(
            mcp.auth, None,
            "the example's MCP server takes no client auth"
        );
        assert!(crate::cel::validate_agent_cel(&example.spec).is_empty());
    }

    fn sandbox_class(max_ttl: &str, default_ttl: &str, workspace: &str) -> SandboxClassSpec {
        SandboxClassSpec {
            egress: Vec::new(),
            image: Some(format!("registry.example/shell@{DIGEST}")),
            image_repository: None,
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "1Gi".to_owned(),
                workspace: workspace.to_owned(),
                requests: None,
            },
            default_ttl: Duration::parse(default_ttl).unwrap(),
            max_ttl: Duration::parse(max_ttl).unwrap(),
            env: BTreeMap::new(),
            nix: false,
            runtime_class_name: None,
            swarm: None,
        }
    }

    fn class_reason(spec: &SandboxClassSpec) -> Option<String> {
        sandbox_class_not_ready(spec).map(|condition| {
            assert_eq!(
                (condition.r#type.as_str(), condition.status.as_str()),
                ("Ready", "False")
            );
            condition.reason
        })
    }

    #[test]
    fn sandbox_class_within_limits_is_ready() {
        assert_eq!(class_reason(&sandbox_class("24h", "1h", "20Gi")), None);
        assert_eq!(class_reason(&sandbox_class("2h", "2h", "2Gi")), None);
        let mut with_env = sandbox_class("24h", "1h", "20Gi");
        with_env.env.insert(
            "HTTP_PROXY".to_owned(),
            "http://proxy.internal:3128".to_owned(),
        );
        with_env
            .env
            .insert("NO_PROXY".to_owned(), "localhost,127.0.0.1".to_owned());
        assert_eq!(class_reason(&with_env), None);

        let mut bad_key = sandbox_class("24h", "1h", "20Gi");
        bad_key.env.insert("BAD-KEY".to_owned(), "1".to_owned());
        assert_eq!(
            class_reason(&bad_key).as_deref(),
            Some(reason::INVALID_SPEC)
        );

        let mut bad_val = sandbox_class("24h", "1h", "20Gi");
        bad_val.env.insert("OK_KEY".to_owned(), "a\0b".to_owned());
        assert_eq!(
            class_reason(&bad_val).as_deref(),
            Some(reason::INVALID_SPEC)
        );
    }

    #[test]
    fn swarm_shared_sandbox_class_checks_runtime_class_and_caches() {
        use daimyo_types::crd::{SharedCache, SwarmSharedSpec};
        let cache = |name: &str, path: &str, size: &str| SharedCache {
            name: name.to_owned(),
            path: path.to_owned(),
            size: size.to_owned(),
        };
        let mut shared = sandbox_class("24h", "1h", "20Gi");
        shared.runtime_class_name = Some("kata-swarm".to_owned());
        shared.swarm = Some(SwarmSharedSpec {
            caches: vec![cache("cargo", "/cache/cargo", "20Gi")],
            idle_ttl: Some(Duration::parse("30m").unwrap()),
            ..Default::default()
        });
        assert_eq!(class_reason(&shared), None);

        let mut bad_runtime = shared.clone();
        bad_runtime.runtime_class_name = Some("Kata_Swarm".to_owned());
        assert_eq!(
            class_reason(&bad_runtime).as_deref(),
            Some(reason::INVALID_SPEC)
        );
        for bad in [
            cache("Cargo", "/cache/cargo", "1Gi"),
            cache("cargo", "cache/cargo", "1Gi"),
            cache("cargo", "/cache/../etc", "1Gi"),
            cache("cargo", "/workspace/cache", "1Gi"),
            cache("cargo", "/nix/var", "1Gi"),
            cache("cargo", "/opt/daimyo/bin", "1Gi"),
            cache("cargo", "/cache/cargo", "lots"),
        ] {
            let mut class = shared.clone();
            class.swarm = Some(SwarmSharedSpec {
                caches: vec![bad.clone()],
                idle_ttl: None,
                ..Default::default()
            });
            assert_eq!(
                class_reason(&class).as_deref(),
                Some(reason::INVALID_SPEC),
                "{bad:?}"
            );
        }
        let mut repeated = shared.clone();
        repeated.swarm = Some(SwarmSharedSpec {
            caches: vec![cache("a", "/a", "1Gi"), cache("a", "/b", "1Gi")],
            idle_ttl: None,
            ..Default::default()
        });
        assert_eq!(
            class_reason(&repeated).as_deref(),
            Some(reason::INVALID_SPEC)
        );
    }

    #[test]
    fn sandbox_class_over_the_limits_is_limit_exceeded() {
        let limit = Some(reason::LIMIT_EXCEEDED.to_owned());
        assert_eq!(class_reason(&sandbox_class("48h", "1h", "2Gi")), limit);
        assert_eq!(class_reason(&sandbox_class("24h", "1h", "100Gi")), limit);
        assert_eq!(class_reason(&sandbox_class("24h", "1h", "22G")), limit);
        assert_eq!(class_reason(&sandbox_class("1h", "2h", "2Gi")), limit);
        assert_eq!(
            class_reason(&sandbox_class("24h", "1h", "lots")),
            Some(reason::INVALID_SPEC.to_owned())
        );
    }

    #[test]
    fn sandbox_class_repository_source_readiness() {
        let repository = Some(reason::IMAGE_REPOSITORY_INVALID.to_owned());
        let mut spec = sandbox_class("24h", "1h", "2Gi");
        spec.image = None;
        spec.image_repository = Some("registry.example/shell".to_owned());
        assert_eq!(class_reason(&spec), None, "a repository class is ready");
        spec.image_repository = Some(String::new());
        assert_eq!(class_reason(&spec), repository);
        spec.image_repository = Some("registry.example/shell:latest".to_owned());
        assert_eq!(class_reason(&spec), repository);
        spec.image_repository = Some("registry.example/shell@sha256:abc".to_owned());
        assert_eq!(class_reason(&spec), repository);
        spec.image_repository = Some("registry.example/team/".to_owned());
        assert_eq!(class_reason(&spec), None, "a repository prefix is ready");
        spec.image_repository = Some("/".to_owned());
        assert_eq!(class_reason(&spec), repository, "a bare slash is no prefix");
        spec.image_repository = Some("registry.example//team/".to_owned());
        assert_eq!(class_reason(&spec), repository, "an empty segment");
        spec.image_repository = Some("registry.example/team//".to_owned());
        assert_eq!(class_reason(&spec), repository, "a doubled trailing slash");
        spec.image_repository = Some("registry.example/shell".to_owned());
        spec.image = Some(format!("registry.example/shell@{DIGEST}"));
        assert_eq!(class_reason(&spec), repository, "both set is not ready");
        spec.image = None;
        spec.image_repository = None;
        assert_eq!(class_reason(&spec), repository, "neither set is not ready");
    }

    #[test]
    fn sandbox_class_names_every_failure() {
        let mut spec = sandbox_class("48h", "72h", "100Gi");
        spec.image = Some("registry.example/shell:latest".to_owned());
        let condition = sandbox_class_not_ready(&spec).expect("not ready");
        assert_eq!(condition.reason, reason::IMAGE_NOT_DIGEST);
        for part in [
            "sha256",
            "maxTtl is 172800s",
            "defaultTtl (259200s)",
            "100Gi",
        ] {
            assert!(condition.message.contains(part), "{}", condition.message);
        }
    }
    #[tokio::test]
    async fn tunnel_grant_validation_rules() {
        use daimyo_types::crd::{GrantSpec, TunnelAuth, TunnelGrant};
        use url::Url;

        let mut spec = agent(&format!("registry.example/echo@{DIGEST}"));
        // Valid wss tunnel
        spec.grants = vec![GrantSpec {
            name: "deskplane-tunnel".to_owned(),
            model: None,
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: Some(TunnelGrant {
                url: Url::parse("wss://deskplane.example.com/api/tunnel").unwrap(),
                auth: TunnelAuth::TaskToken {
                    audience: "deskplane".to_owned(),
                },
                ports: Some(vec![5173, 3000]),
            }),
            kubernetes: None,
        }];
        assert!(compile(&spec).await.is_ok());

        // Valid ws tunnel on localhost
        spec.grants[0].tunnel.as_mut().unwrap().url =
            Url::parse("ws://127.0.0.1:8000/api/tunnel").unwrap();
        assert!(compile(&spec).await.is_ok());

        // Valid ws tunnel in-cluster
        spec.grants[0].tunnel.as_mut().unwrap().url =
            Url::parse("ws://deskplane.deskplane.svc.cluster.local/api/tunnel").unwrap();
        assert!(compile(&spec).await.is_ok());

        // Invalid ws tunnel to external host
        spec.grants[0].tunnel.as_mut().unwrap().url =
            Url::parse("ws://external.example.com/api/tunnel").unwrap();
        let failure = compile(&spec).await.expect_err("ws external refused");
        assert!(has_reason(&failure, reason::TUNNEL_INVALID));

        // Invalid scheme http
        spec.grants[0].tunnel.as_mut().unwrap().url =
            Url::parse("http://127.0.0.1/api/tunnel").unwrap();
        let failure = compile(&spec).await.expect_err("http refused");
        assert!(has_reason(&failure, reason::TUNNEL_INVALID));

        // Empty ports allowlist
        spec.grants[0].tunnel.as_mut().unwrap().url =
            Url::parse("wss://deskplane.example.com/api/tunnel").unwrap();
        spec.grants[0].tunnel.as_mut().unwrap().ports = Some(vec![]);
        let failure = compile(&spec).await.expect_err("empty ports refused");
        assert!(has_reason(&failure, reason::TUNNEL_INVALID));

        // Port 0
        spec.grants[0].tunnel.as_mut().unwrap().ports = Some(vec![0]);
        let failure = compile(&spec).await.expect_err("port 0 refused");
        assert!(has_reason(&failure, reason::TUNNEL_INVALID));

        // Reserved port 15006
        spec.grants[0].tunnel.as_mut().unwrap().ports = Some(vec![15006]);
        let failure = compile(&spec).await.expect_err("reserved 15006 refused");
        assert!(has_reason(&failure, reason::TUNNEL_INVALID));

        // Reserved port 8080
        spec.grants[0].tunnel.as_mut().unwrap().ports = Some(vec![8080]);
        let failure = compile(&spec).await.expect_err("reserved 8080 refused");
        assert!(has_reason(&failure, reason::TUNNEL_INVALID));
    }

    /// The researcher on the molecule harness, with only grants a wasm run serves.
    fn molecule_agent() -> AgentSpec {
        let mut spec = harness_agent();
        let harness = spec.harness.as_mut().unwrap();
        harness.kind = HarnessKind::Molecule;
        harness.tools.web = daimyo_types::tool_policy::HarnessTool::Toggle(false);
        spec
    }

    async fn compile_molecule(agent: &AgentSpec) -> Result<CompiledRevision, Vec<Condition>> {
        let images =
            HarnessImages::from([(HarnessKind::Molecule, format!("molecule-agent@{DIGEST}"))]);
        compile_revision(
            agent,
            Some(&json!({})),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
    }

    #[tokio::test]
    async fn molecule_agent_compiles_onto_the_pinned_component() {
        let compiled = compile_molecule(&molecule_agent())
            .await
            .expect("a molecule agent with model grants compiles");
        assert_eq!(compiled.harness, Some(HarnessKind::Molecule));
        assert_eq!(compiled.image, format!("molecule-agent@{DIGEST}"));
        assert_eq!(compiled.config_contents["harness"]["kind"], "molecule");
    }

    #[tokio::test]
    async fn molecule_models_example_compiles_with_separate_grants() {
        let manifest: Value = serde_yaml::from_str(include_str!(
            "../../../deploy/examples/molecule-models.yaml"
        ))
        .unwrap();
        let mut agent: daimyo_types::crd::Agent = serde_json::from_value(manifest).unwrap();
        let compiled = compile_molecule(&agent.spec).await.unwrap();
        let doc = &compiled.config_contents["harness"];
        assert_eq!(doc["model"], "moira/strong");
        assert_eq!(doc["modelGrants"]["aether/qwen3-vl-reranker-8b"], "skills");
        assert_eq!(doc["modelGrants"]["moira/balanced"], "models");
        assert_eq!(
            doc["roleFallbacks"]["compaction"],
            json!(["moira/balanced"])
        );
        assert_eq!(doc["roleFallbacks"]["subagent"], json!(["moira/strong"]));
        agent.spec.harness.as_mut().unwrap().models =
            serde_json::from_value(json!({"primary":"moira/flash"})).unwrap();
        let short = compile_molecule(&agent.spec).await.unwrap();
        assert_eq!(short.config_contents["harness"]["model"], "moira/flash");
        assert!(short.config_contents["harness"]["fallbackModels"].is_null());
        assert_eq!(
            short.config_contents["harness"]["models"]["decision"],
            "gemini/gemini-decision-2"
        );
    }

    #[tokio::test]
    async fn molecule_model_chains_are_independent_and_grant_checked() {
        let mut spec = molecule_agent();
        let harness = spec.harness.as_mut().unwrap();
        harness.model.clear();
        harness.models = serde_json::from_value(json!({
            "primary":{"model":"shared","fallbacks":["backup"]},
            "compaction":{"model":"shared","fallbacks":["cheap"]},
            "subagent":"worker",
            "decision":{"model":"decision","fallbacks":["local/skill-reranker"]}
        }))
        .unwrap();
        let aliases = [
            "shared",
            "backup",
            "cheap",
            "worker",
            "decision",
            "local/skill-reranker",
        ];
        spec.grants[0].model.as_mut().unwrap().models =
            aliases.iter().map(|s| s.to_string()).collect();
        let compiled = compile_molecule(&spec).await.unwrap();
        let doc = &compiled.config_contents["harness"];
        assert_eq!(doc["model"], "shared");
        assert_eq!(doc["fallbackModels"], json!(["backup"]));
        assert_eq!(doc["roleFallbacks"]["compaction"], json!(["cheap"]));
        assert_eq!(
            doc["roleFallbacks"]["decision"],
            json!(["local/skill-reranker"])
        );
        assert!(doc["roleFallbacks"]["subagent"].is_null());
        let op = "ask".parse().unwrap();
        let narrowed = compiled.harness_narrowed_models(&op, None).unwrap();
        assert_eq!(narrowed.len(), aliases.len());
        assert!(aliases.iter().all(|a| narrowed.iter().any(|m| m == a)));
        spec.harness.as_mut().unwrap().model = "shared".into();
        assert!(compile_molecule(&spec).await.is_err());
        spec.harness.as_mut().unwrap().model.clear();
        spec.grants[0].model.as_mut().unwrap().models.pop();
        assert!(compile_molecule(&spec).await.is_err());
    }

    #[tokio::test]
    async fn molecule_decision_is_grant_checked_and_survives_key_narrowing() {
        let mut spec = molecule_agent();
        let bare = compile_molecule(&spec).await.unwrap();
        assert!(bare.config_contents["harness"]["models"].is_null());
        let default = "gemini/gemini-decision-2";
        spec.grants.push(serde_json::from_value(json!({"name":"router","model":{"models":[default,"decision-alias"],"budgetUsd":1}})).unwrap());
        for alias in [default, "decision-alias"] {
            if alias != default {
                spec.harness.as_mut().unwrap().models.decision = Some(alias.into());
            }
            let compiled = compile_molecule(&spec).await.unwrap();
            let doc = &compiled.config_contents["harness"];
            assert_eq!(doc["models"]["decision"], alias);
            assert_eq!(doc["decisionGrant"], "router");
            let narrowed = compiled
                .harness_narrowed_models(&"ask".parse().unwrap(), None)
                .unwrap();
            assert_eq!(narrowed.iter().filter(|m| m.as_str() == alias).count(), 1);
            assert_eq!(narrowed.len(), 2);
        }
        spec.harness.as_mut().unwrap().models.decision = Some("missing".into());
        assert!(compile_molecule(&spec).await.is_err());
    }

    #[tokio::test]
    async fn molecule_agent_refuses_what_a_wasm_run_cannot_serve() {
        let refused = |mutate: fn(&mut AgentSpec)| async move {
            let mut spec = molecule_agent();
            mutate(&mut spec);
            let failure = compile_molecule(&spec).await.expect_err("refused");
            assert!(
                has_reason(&failure, reason::HARNESS_UNSUPPORTED),
                "{failure:?}"
            );
        };
        refused(|spec| {
            spec.harness.as_mut().unwrap().tools.web =
                daimyo_types::tool_policy::HarnessTool::Toggle(true);
        })
        .await;
        refused(|spec| {
            spec.harness.as_mut().unwrap().image = Some(format!("custom@{DIGEST}"));
        })
        .await;
        // Disabling `tools.bash` is supported on Molecule (enforced natively
        // via `shell_enabled: false` in the host and guest agent).
        let mut no_bash = molecule_agent();
        no_bash.harness.as_mut().unwrap().tools.bash =
            daimyo_types::tool_policy::HarnessTool::Toggle(false);
        let compiled = compile_molecule(&no_bash)
            .await
            .expect("bash=false allowed");
        assert_eq!(
            compiled.config_contents["harness"]["tools"]["bash"],
            json!(false)
        );
        refused(|spec| {
            spec.grants.push(
                serde_json::from_value(json!({
                    "name": "k8s",
                    "kubernetes": {"serviceAccount": "default"}
                }))
                .unwrap(),
            );
        })
        .await;
    }

    #[tokio::test]
    async fn molecule_agent_accepts_s3_grant() {
        let mut spec = molecule_agent();
        spec.grants.push(
            serde_json::from_value(json!({
                "name": "bucket",
                "s3": {"prefixes": [
                    {"prefix": "shared/", "access": "read"},
                    {"prefix": "<self>out/", "access": "write"}
                ]}
            }))
            .unwrap(),
        );
        let compiled = compile_molecule(&spec)
            .await
            .expect("molecule agents support s3 grants");
        assert_eq!(compiled.harness, Some(HarnessKind::Molecule));
    }

    #[tokio::test]
    async fn molecule_agent_accepts_tunnel_grant_and_refuses_kubernetes_grant() {
        let mut spec = molecule_agent();
        spec.grants.push(
            serde_json::from_value(json!({
                "name": "browser-tunnel",
                "tunnel": {
                    "url": "wss://desktop.example/api/tunnel",
                    "auth": {"taskToken": {"audience": "deskplane"}}
                }
            }))
            .unwrap(),
        );
        let compiled = compile_molecule(&spec)
            .await
            .expect("molecule agents support tunnel grants via swarm sandbox peer container");
        assert_eq!(compiled.harness, Some(HarnessKind::Molecule));

        let mut with_k8s = molecule_agent();
        with_k8s.grants.push(
            serde_json::from_value(json!({
                "name": "kube",
                "kubernetes": {"serviceAccount": "viewer"}
            }))
            .unwrap(),
        );
        let failure = compile_molecule(&with_k8s)
            .await
            .expect_err("kubernetes grants remain refused on molecule");
        assert!(
            has_reason(&failure, reason::HARNESS_UNSUPPORTED),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn molecule_agent_accepts_sandboxes_for_private_trust_and_still_refuses_external() {
        let mut spec = molecule_agent();
        spec.sandboxes = vec!["linux-dev".to_owned()];
        let compiled = compile_molecule(&spec)
            .await
            .expect("private molecule agents allow SandboxClass escape hatch");
        assert_eq!(compiled.harness, Some(HarnessKind::Molecule));
        assert_eq!(compiled.sandboxes, vec!["linux-dev".to_owned()]);

        let mut external = molecule_agent();
        external.trust = daimyo_types::crd::AgentTrust::External;
        external.sandboxes = vec!["linux-dev".to_owned()];
        let failure = compile_molecule(&external)
            .await
            .expect_err("external trust must still refuse sandboxes on molecule");
        assert!(
            failure
                .iter()
                .any(|c| c.message.contains("sandboxes:linux-dev")),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn molecule_agent_accepts_durable_resume() {
        let mut spec = molecule_agent();
        spec.durability = Some(DurabilitySpec {
            on_lost: daimyo_types::crd::OnLost::Resume,
            max_resumes: Some(3),
        });
        let compiled = compile_molecule(&spec)
            .await
            .expect("molecule agents support durability.onLost: resume");
        assert_eq!(compiled.harness, Some(HarnessKind::Molecule));
        assert_eq!(
            compiled.durability,
            Some(DurabilitySpec {
                on_lost: daimyo_types::crd::OnLost::Resume,
                max_resumes: Some(3),
            })
        );
    }

    /// The grants of `deploy/examples/tool-files.yaml`: an mcp grant with an
    /// upload and a download rule, and the internal http grant they name.
    fn file_grants() -> Vec<GrantSpec> {
        serde_json::from_value(json!([
            {"name": "nextcloud", "mcp": {
                "url": "http://gateway.example/mcp/nextcloud",
                "tools": ["nc_list", "nc_read", {"name": "nc_write", "policy": "ask"}],
                "files": [
                    {"tool": "nc_write", "upload": {
                        "argument": "content", "via": "nextcloud_files",
                        "path": "/remote.php/dav/files/abc/{path}",
                        "headers": [
                            {"name": "If-Match", "argument": "if_match"},
                            {"name": "If-None-Match", "value": "*", "unlessArgument": "if_match"},
                        ]}},
                    {"tool": "nc_read", "download": {
                        "via": "nextcloud_files",
                        "path": "/remote.php/dav/files/abc/{path}"}},
                ],
            }},
            {"name": "nextcloud_files", "http": {
                "baseUrl": "http://nextcloud.example",
                "pathPrefixes": ["/remote.php/dav/files/abc/"],
                "internal": true,
            }},
        ]))
        .unwrap()
    }

    #[tokio::test]
    async fn file_rules_compile_and_ride_the_revision() {
        let mut spec = harness_agent();
        let before = compile(&spec)
            .await
            .expect("the agent compiles")
            .content_hash;
        spec.grants.extend(file_grants());
        let compiled = compile(&spec).await.expect("valid file rules compile");
        let mcp = compiled
            .grants
            .iter()
            .find_map(|grant| grant.mcp.as_ref())
            .unwrap();
        assert_eq!(mcp.files.as_ref().unwrap().len(), 2);
        let http = compiled
            .grants
            .iter()
            .find_map(|grant| grant.http.as_ref())
            .unwrap();
        assert!(http.internal);
        assert_ne!(
            compiled.content_hash, before,
            "the rules are part of the revision"
        );
    }

    #[tokio::test]
    async fn broken_file_rules_are_refused_with_the_reason() {
        /// Breaks one thing about the grant's `files` list.
        type Break = fn(&mut Value);
        // Each mutation breaks one thing the compiler checks (§9.6).
        let cases: [(&str, Break); 9] = [
            ("is not an http grant", |files| {
                files[0]["upload"]["via"] = json!("nextcloud");
            }),
            ("is not an http grant", |files| {
                files[1]["download"]["via"] = json!("missing");
            }),
            ("is not in the grant's tools", |files| {
                files[0]["tool"] = json!("nc_delete");
            }),
            ("more than one upload rule", |files| {
                let again = files[0].clone();
                files.as_array_mut().unwrap().push(again);
            }),
            ("more than one download rule", |files| {
                let again = files[1].clone();
                files.as_array_mut().unwrap().push(again);
            }),
            ("must start with /", |files| {
                files[0]["upload"]["path"] = json!("remote.php/{path}");
            }),
            ("placeholder", |files| {
                files[1]["download"]["path"] = json!("/dav/{$file}");
            }),
            ("neither upload nor download", |files| {
                files[1].as_object_mut().unwrap().remove("download");
            }),
            ("is set by the sidecar", |files| {
                files[0]["upload"]["headers"][0]["name"] = json!("Authorization");
            }),
        ];
        for (expected, mutate) in cases {
            let mut grants = serde_json::to_value(file_grants()).unwrap();
            mutate(&mut grants[0]["mcp"]["files"]);
            let mut spec = harness_agent();
            spec.grants
                .extend(serde_json::from_value::<Vec<GrantSpec>>(grants).unwrap());
            let failure = compile(&spec).await.expect_err(expected);
            assert!(
                failure.iter().any(|condition| {
                    condition.reason == reason::FILE_RULE_INVALID
                        && condition.message.contains(expected)
                        && condition.message.contains("\"nextcloud\"")
                }),
                "{expected}: {failure:?}"
            );
        }
        // Without an allowlist any tool may carry a rule, and a glob entry
        // covers the tools it matches.
        for tools in [Value::Null, json!(["nc_*"])] {
            let mut grants = serde_json::to_value(file_grants()).unwrap();
            grants[0]["mcp"]["tools"] = tools;
            let mut spec = harness_agent();
            spec.grants
                .extend(serde_json::from_value::<Vec<GrantSpec>>(grants).unwrap());
            compile(&spec)
                .await
                .expect("the rules' tools are forwarded");
        }
    }

    #[tokio::test]
    async fn git_author_is_recorded_in_the_revision_and_changes_its_hash() {
        let mut spec = harness_agent();
        let before = compile(&spec).await.unwrap();
        assert_eq!(before.git_author, None);
        assert!(
            serde_json::to_value(&before)
                .unwrap()
                .get("gitAuthor")
                .is_none(),
            "a revision without an author hashes as it did before it"
        );
        let author = daimyo_types::crd::GitAuthor {
            name: "Cicada".to_owned(),
            email: "cicada@noreply.shdr.ch".to_owned(),
        };
        spec.git = Some(daimyo_types::crd::AgentGit {
            author: Some(author.clone()),
        });
        let compiled = compile(&spec).await.unwrap();
        assert_eq!(compiled.git_author, Some(author));
        assert_ne!(compiled.content_hash, before.content_hash);
    }

    #[tokio::test]
    async fn mounts_compile_are_named_in_the_prompt_and_are_validated() {
        let mount = |name: &str| daimyo_types::mounts::AgentMount {
            name: name.to_owned(),
            claim: "media-library".to_owned(),
            read_only: true,
            sub_path: None,
        };
        let mut spec = harness_agent();
        let before = compile(&spec).await.unwrap();
        assert!(
            serde_json::to_value(&before)
                .unwrap()
                .get("mounts")
                .is_none(),
            "a revision without mounts hashes as it did before them"
        );
        spec.mounts = vec![mount("media")];
        let compiled = compile(&spec).await.expect("a valid mount compiles");
        assert_eq!(compiled.mounts, spec.mounts);
        assert_ne!(compiled.content_hash, before.content_hash);
        let prompt = compiled.config_contents["harness"]["systemPrompt"]
            .as_str()
            .unwrap();
        assert!(prompt.contains("`/mnt/media/` (read-only)"), "{prompt}");

        for (expected, mounts) in [
            ("more than once", vec![mount("media"), mount("media")]),
            ("DNS label", vec![mount("Media")]),
            ("PersistentVolumeClaim name", {
                let mut bad = mount("media");
                bad.claim = "../etc".to_owned();
                vec![bad]
            }),
            ("subPath", {
                let mut bad = mount("media");
                bad.sub_path = Some("../other".to_owned());
                vec![bad]
            }),
        ] {
            spec.mounts = mounts;
            let failure = compile(&spec).await.expect_err(expected);
            assert!(
                failure.iter().any(|condition| {
                    condition.reason == reason::MOUNT_INVALID
                        && condition.message.contains(expected)
                }),
                "{expected}: {failure:?}"
            );
        }

        // A wasm run supports read-only PVC mounts and memory mounts, but refuses read-write PVC mounts.
        let mut molecule = molecule_agent();
        molecule.mounts = vec![mount("media")];
        compile_molecule(&molecule)
            .await
            .expect("read-only mounts compile on molecule");
        let mut rw_mount = mount("media");
        rw_mount.read_only = false;
        molecule.mounts = vec![rw_mount];
        let failure = compile_molecule(&molecule).await.expect_err("refused");
        assert!(
            failure.iter().any(|condition| {
                condition.reason == reason::HARNESS_UNSUPPORTED
                    && condition.message.contains("read-write mounts")
            }),
            "{failure:?}"
        );
        let mut external = harness_agent();
        external.grants.clear();
        external.trust = daimyo_types::crd::AgentTrust::External;
        external.mounts = vec![mount("media")];
        let failure = compile(&external).await.expect_err("refused");
        assert!(
            failure.iter().any(|condition| {
                condition.reason == reason::EXTERNAL_AGENT_GRANT_DENIED
                    && condition.message.contains("mounts:media")
            }),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn molecule_agent_keeps_git_and_mcp_grants() {
        let mut spec = molecule_agent();
        spec.grants.push(
            serde_json::from_value(
                json!({"name": "repo", "git": {"repo": "so/*", "access": "write"}}),
            )
            .unwrap(),
        );
        spec.grants.push(
            serde_json::from_value(json!({"name": "web", "mcp": {"url": "http://mcp.example/mcp", "tools": ["search"]}}))
                .unwrap(),
        );
        spec.grants.push(
            serde_json::from_value(json!({
                "name": "api",
                "http": {"baseUrl": "https://api.example", "pathPrefixes": ["/v1"]}
            }))
            .unwrap(),
        );
        spec.harness.as_mut().unwrap().system_prompt = Some(
            daimyo_types::crd::PromptSource::Inline("Custom system prompt".to_owned()),
        );
        spec.harness.as_mut().unwrap().system_prompt_mode =
            daimyo_types::crd::SystemPromptMode::Replace;
        spec.harness.as_mut().unwrap().timezone = Some("America/Toronto".to_owned());
        spec.calls.push("helper.ask".to_owned());
        let compiled = compile_molecule(&spec)
            .await
            .expect("git, http, mcp, replace prompt and timezone reach a molecule run");
        assert_eq!(
            compiled.config_contents["harness"]["systemPromptMode"],
            "replace"
        );
        assert_eq!(
            compiled.config_contents["harness"]["timezone"],
            "America/Toronto"
        );
        assert_eq!(compiled.calls, vec!["helper.ask".to_owned()]);
    }

    #[tokio::test]
    async fn molecule_temperature_and_reasoning_effort_compile_and_validate() {
        let mut spec = molecule_agent();
        let h = spec.harness.as_mut().unwrap();
        h.temperature = Some(0.0);
        h.reasoning_effort = Some("high".to_owned());
        let compiled = compile_molecule(&spec)
            .await
            .expect("molecule accepts temperature and reasoningEffort");
        assert_eq!(
            compiled.config_contents["harness"]["temperature"],
            json!(0.0)
        );
        assert_eq!(
            compiled.config_contents["harness"]["reasoningEffort"],
            "high"
        );

        // Out-of-range temperature is refused.
        let mut bad_temp = molecule_agent();
        bad_temp.harness.as_mut().unwrap().temperature = Some(2.5);
        let failure = compile_molecule(&bad_temp).await.unwrap_err();
        assert!(
            failure
                .iter()
                .any(|c| c.message.contains("harness.temperature")),
            "{failure:?}"
        );

        // Blank reasoningEffort is refused.
        let mut bad_effort = molecule_agent();
        bad_effort.harness.as_mut().unwrap().reasoning_effort = Some("  ".to_owned());
        let failure = compile_molecule(&bad_effort).await.unwrap_err();
        assert!(
            failure
                .iter()
                .any(|c| c.message.contains("harness.reasoningEffort")),
            "{failure:?}"
        );

        // omp and claude-code accept low, medium, high reasoningEffort and reject unsupported levels.
        let cli_image = format!("registry.example/harness@{DIGEST}");
        for kind in [HarnessKind::Omp, HarnessKind::ClaudeCode] {
            for level in ["low", "medium", "high"] {
                let mut cli = harness_agent();
                cli.harness.as_mut().unwrap().kind = kind;
                cli.harness.as_mut().unwrap().image = Some(cli_image.clone());
                cli.harness.as_mut().unwrap().reasoning_effort = Some(level.to_owned());
                let compiled = compile(&cli)
                    .await
                    .expect("omp and claude-code accept low/medium/high reasoningEffort");
                assert_eq!(
                    compiled.config_contents["harness"]["reasoningEffort"],
                    level
                );
            }
            let mut bad_level = harness_agent();
            bad_level.harness.as_mut().unwrap().kind = kind;
            bad_level.harness.as_mut().unwrap().image = Some(cli_image.clone());
            bad_level.harness.as_mut().unwrap().reasoning_effort = Some("extreme".to_owned());
            let failure = compile(&bad_level).await.unwrap_err();
            assert!(
                failure
                    .iter()
                    .any(|c| c.reason == reason::HARNESS_UNSUPPORTED
                        && c.message.contains("harness.reasoningEffort")),
                "{failure:?}"
            );
        }

        // Non-molecule harness refuses temperature; strands refuses reasoningEffort.
        let mut non_mol = harness_agent();
        non_mol.harness.as_mut().unwrap().kind = HarnessKind::Strands;
        non_mol.harness.as_mut().unwrap().temperature = Some(0.2);
        non_mol.harness.as_mut().unwrap().reasoning_effort = Some("low".to_owned());
        let failure = compile(&non_mol).await.unwrap_err();
        assert!(
            failure
                .iter()
                .any(|c| c.message.contains("harness.temperature is not supported")),
            "{failure:?}"
        );
        assert!(
            failure.iter().any(|c| c
                .message
                .contains("harness.reasoningEffort is not supported")),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn mcp_dependencies_and_ask_user_are_independent_of_harness_kind() {
        for kind in HarnessKind::ALL {
            let mut spec = if kind.is_molecule() {
                molecule_agent()
            } else {
                harness_agent()
            };
            let harness = spec.harness.as_mut().unwrap();
            harness.kind = kind;
            if !kind.is_molecule() {
                harness.image = Some(format!("registry.example/daimyo-harness-{kind}@{DIGEST}"));
            }
            harness.tools.ask_user = Some(false);
            spec.grants.push(
                serde_json::from_value(
                    json!({"name":"home","mcp":{"url":"http://home.test/mcp","tools":["*"]}}),
                )
                .unwrap(),
            );
            spec.grants.push(
                serde_json::from_value(
                    json!({"name":"extra","mcp":{"url":"http://extra.test/mcp","optional":true,"onDemand":true}}),
                )
                .unwrap(),
            );
            let compiled = if kind.is_molecule() {
                compile_molecule(&spec).await
            } else {
                compile(&spec).await
            }
            .unwrap();
            let doc = &compiled.config_contents["harness"];
            assert_eq!(doc["tools"]["askUser"], false);
            assert_eq!(doc["requiredMcpServers"], json!(["home"]));
            assert_eq!(doc["onDemandMcpServers"], json!(["extra"]));
        }
    }

    #[tokio::test]
    async fn agy_harness_compiles_without_model_grant_and_accepts_xhigh() {
        let mut spec = harness_agent();
        spec.grants.clear();
        let harness = spec.harness.as_mut().unwrap();
        harness.kind = HarnessKind::Agy;
        harness.model = "gemini-helium-high".to_owned();
        harness.reasoning_effort = Some("xhigh".to_owned());
        harness.image = Some(format!("registry.example/daimyo-harness-agy@{DIGEST}"));
        let compiled = compile(&spec)
            .await
            .expect("agy compiles without any LiteLLM model grant");
        assert_eq!(compiled.harness, Some(HarnessKind::Agy));
        assert_eq!(compiled.config_contents["harness"]["kind"], "agy");
        assert_eq!(
            compiled.config_contents["harness"]["model"],
            "gemini-helium-high"
        );
        assert_eq!(
            compiled.config_contents["harness"]["reasoningEffort"],
            "xhigh"
        );
    }

    #[tokio::test]
    async fn molecule_plan_flag_compiles_and_rejects_other_harnesses() {
        let mut spec = molecule_agent();
        let compiled = compile_molecule(&spec).await.unwrap();
        assert!(compiled.config_contents["harness"].get("plan").is_none());

        spec.harness.as_mut().unwrap().plan = Some(false);
        let compiled = compile_molecule(&spec).await.unwrap();
        assert_eq!(compiled.config_contents["harness"]["plan"], json!(false));

        spec.harness.as_mut().unwrap().plan = Some(true);
        let compiled = compile_molecule(&spec).await.unwrap();
        assert_eq!(compiled.config_contents["harness"]["plan"], json!(true));

        let mut other = harness_agent();
        other.harness.as_mut().unwrap().plan = Some(false);
        let failure = compile(&other).await.unwrap_err();
        assert!(
            failure
                .iter()
                .any(|c| c.message.contains("harness.plan is not supported")),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn molecule_limits_compile_and_validate() {
        let mut spec = molecule_agent();
        let compiled = compile_molecule(&spec).await.unwrap();
        for name in [
            "childMaxTurns",
            "answerRepairAttempts",
            "maxIdenticalFailures",
        ] {
            assert!(compiled.config_contents["harness"].get(name).is_none());
        }
        let harness = spec.harness.as_mut().unwrap();
        harness.child_max_turns = Some(10);
        harness.answer_repair_attempts = Some(2);
        harness.max_identical_failures = Some(3);
        let compiled = compile_molecule(&spec).await.unwrap();
        for (name, value) in [
            ("childMaxTurns", 10),
            ("answerRepairAttempts", 2),
            ("maxIdenticalFailures", 3),
        ] {
            assert_eq!(compiled.config_contents["harness"][name], value);
        }
        let harness = spec.harness.as_mut().unwrap();
        harness.child_max_turns = Some(0);
        harness.answer_repair_attempts = Some(0);
        harness.max_identical_failures = Some(0);
        let failure = compile_molecule(&spec).await.unwrap_err();
        for name in [
            "childMaxTurns",
            "answerRepairAttempts",
            "maxIdenticalFailures",
        ] {
            assert!(
                failure.iter().any(|c| c
                    .message
                    .contains(&format!("harness.{name} must be positive"))),
                "{failure:?}"
            );
        }
        let mut spec = harness_agent();
        let harness = spec.harness.as_mut().unwrap();
        harness.child_max_turns = Some(1);
        harness.answer_repair_attempts = Some(1);
        harness.max_identical_failures = Some(1);
        spec.operations.push(OperationSpec {
            name: OperationName::new("limited").unwrap(),
            input_schema: None,
            output_schema: None,
            deadline: None,
            prompt_template: None,
            harness: Some(daimyo_types::crd::OperationHarnessOverride {
                child_max_turns: Some(1),
                answer_repair_attempts: Some(1),
                max_identical_failures: Some(1),
                ..Default::default()
            }),
        });
        let failure = compile(&spec).await.unwrap_err();
        for name in [
            "childMaxTurns",
            "answerRepairAttempts",
            "maxIdenticalFailures",
        ] {
            for prefix in ["harness", "operations[limited].harness"] {
                assert!(
                    failure.iter().any(|c| c
                        .message
                        .contains(&format!("{prefix}.{name} is not supported"))),
                    "{failure:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn operation_harness_overrides_validate_render_fingerprint_and_narrow_models() {
        let mut spec = molecule_agent();
        spec.grants[0].model.as_mut().unwrap().models = vec![
            "moira/frontier".to_owned(),
            "moira/strong".to_owned(),
            "moira/balanced".to_owned(),
        ];
        spec.harness.as_mut().unwrap().model = "moira/strong".to_owned();
        spec.harness.as_mut().unwrap().skills = vec!["shared".to_owned()];
        spec.config = Some(ConfigRef {
            bundle: "skills-bundle".to_owned(),
            version: 1,
        });
        spec.operations = vec![
            OperationSpec {
                name: OperationName::new("default-op").unwrap(),
                input_schema: None,
                output_schema: None,
                deadline: None,
                prompt_template: None,
                harness: None,
            },
            OperationSpec {
                name: OperationName::new("deep-op").unwrap(),
                input_schema: None,
                output_schema: None,
                deadline: None,
                prompt_template: None,
                harness: Some(daimyo_types::crd::OperationHarnessOverride {
                    model: Some("moira/frontier".to_owned()),
                    reasoning_effort: Some("high".to_owned()),
                    temperature: Some(0.2),
                    max_turns: Some(12),
                    child_max_turns: Some(4),
                    answer_repair_attempts: Some(2),
                    max_identical_failures: Some(3),
                    skills: Some(vec!["deep-only".to_owned()]),
                    system_prompt: Some("Deep op instructions.".to_owned()),
                }),
            },
        ];

        let bundle = json!({"files": {
            "skills/shared/SKILL.md": "# shared",
            "skills/deep-only/SKILL.md": "# deep",
        }});
        let images =
            HarnessImages::from([(HarnessKind::Molecule, format!("molecule-agent@{DIGEST}"))]);

        let compiled =
            compile_revision(&spec, Some(&bundle), &InMemorySchemas::new(), &images, &[])
                .await
                .expect("valid operation harness overrides compile");

        assert_eq!(
            compiled.config_contents["harness"]["defaultSkills"],
            json!(["shared"])
        );
        assert!(compiled.config_contents["harness"]["skills"]["deep-only"].is_object());
        let ops = compiled.config_contents["harness"]["operations"]
            .as_array()
            .unwrap();
        assert_eq!(ops[1]["name"], "deep-op");
        assert_eq!(ops[1]["harness"]["model"], "moira/frontier");
        assert_eq!(ops[1]["harness"]["reasoningEffort"], "high");
        assert_eq!(ops[1]["harness"]["temperature"], json!(0.2));
        assert_eq!(ops[1]["harness"]["maxTurns"], 12);
        assert_eq!(ops[1]["harness"]["childMaxTurns"], 4);
        assert_eq!(ops[1]["harness"]["answerRepairAttempts"], 2);
        assert_eq!(ops[1]["harness"]["maxIdenticalFailures"], 3);
        assert_eq!(ops[1]["harness"]["skills"], json!(["deep-only"]));
        assert_eq!(ops[1]["harness"]["systemPrompt"], "Deep op instructions.");

        // Precedence cascade & model narrowing.
        let default_op = OperationName::new("default-op").unwrap();
        let deep_op = OperationName::new("deep-op").unwrap();
        assert_eq!(
            compiled
                .effective_harness_model(&default_op, None)
                .as_deref(),
            Some("moira/strong")
        );
        assert_eq!(
            compiled.effective_harness_model(&deep_op, None).as_deref(),
            Some("moira/frontier")
        );
        assert_eq!(
            compiled
                .effective_harness_model(&deep_op, Some("moira/balanced"))
                .as_deref(),
            Some("moira/balanced")
        );
        assert_eq!(
            compiled.harness_narrowed_models(&deep_op, Some("moira/balanced")),
            Some(vec!["moira/balanced".to_owned()])
        );

        // Changing operation harness override bumps fingerprint.
        let mut bumped = spec.clone();
        bumped.operations[1].harness.as_mut().unwrap().temperature = Some(0.5);
        let compiled_bumped = compile_revision(
            &bumped,
            Some(&bundle),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap();
        assert_ne!(compiled.content_hash, compiled_bumped.content_hash);

        // Image agent setting operations[].harness fails with HarnessUnsupported.
        let mut image_spec = agent(&format!("registry.example/marrow@{DIGEST}"));
        image_spec.operations[0].harness = Some(daimyo_types::crd::OperationHarnessOverride {
            model: Some("moira/strong".to_owned()),
            ..Default::default()
        });
        let err = compile(&image_spec).await.unwrap_err();
        assert!(has_reason(&err, reason::HARNESS_UNSUPPORTED), "{err:?}");

        // Ungranted op.harness.model fails with HarnessModelNotGranted.
        let mut ungranted = spec.clone();
        ungranted.operations[1].harness.as_mut().unwrap().model = Some("moira/secret".to_owned());
        let err = compile_revision(
            &ungranted,
            Some(&bundle),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap_err();
        assert!(
            has_reason(&err, reason::HARNESS_MODEL_NOT_GRANTED),
            "{err:?}"
        );

        // Missing op.harness.skills fails with SkillInvalid.
        let mut missing_skill = spec.clone();
        missing_skill.operations[1].harness.as_mut().unwrap().skills =
            Some(vec!["nope".to_owned()]);
        let err = compile_revision(
            &missing_skill,
            Some(&bundle),
            &InMemorySchemas::new(),
            &images,
            &[],
        )
        .await
        .unwrap_err();
        assert!(has_reason(&err, reason::SKILL_INVALID), "{err:?}");

        // Claude Code accepts op.harness.reasoningEffort (low/medium/high) but still refuses temperature.
        let mut claude = harness_agent();
        claude.operations = vec![OperationSpec {
            name: OperationName::new("ask").unwrap(),
            input_schema: None,
            output_schema: None,
            deadline: None,
            prompt_template: None,
            harness: Some(daimyo_types::crd::OperationHarnessOverride {
                reasoning_effort: Some("high".to_owned()),
                ..Default::default()
            }),
        }];
        let compiled_claude = compile(&claude)
            .await
            .expect("claude-code accepts valid operation reasoningEffort");
        assert_eq!(
            compiled_claude.effective_reasoning_effort(&OperationName::new("ask").unwrap(), None),
            Some("high".to_owned())
        );
        assert_eq!(
            compiled_claude
                .effective_reasoning_effort(&OperationName::new("ask").unwrap(), Some("low")),
            Some("low".to_owned())
        );

        // Strands refuses both op.harness.temperature & op.harness.reasoningEffort.
        let mut strands = harness_agent();
        strands.harness.as_mut().unwrap().kind = HarnessKind::Strands;
        strands.operations = vec![OperationSpec {
            name: OperationName::new("ask").unwrap(),
            input_schema: None,
            output_schema: None,
            deadline: None,
            prompt_template: None,
            harness: Some(daimyo_types::crd::OperationHarnessOverride {
                temperature: Some(0.1),
                reasoning_effort: Some("high".to_owned()),
                ..Default::default()
            }),
        }];
        let err = compile(&strands).await.unwrap_err();
        assert!(
            err.iter()
                .any(|c| c.reason == reason::HARNESS_UNSUPPORTED
                    && c.message.contains("temperature")),
            "{err:?}"
        );
        assert!(
            err.iter().any(|c| c.reason == reason::HARNESS_UNSUPPORTED
                && c.message.contains("reasoningEffort")),
            "{err:?}"
        );
    }
}
