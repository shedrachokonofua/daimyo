//! Pure compilation of an `Agent` plus a config bundle into a revision (§6.2).

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use k8s_openapi::api::core::v1::ConfigMap;
use kube::Api;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use daimyo_types::crd::{
    AgentSpec, Condition, ConfigRef, Duration, GrantSpec, OperationSpec, Resources, SchemaRef,
};
use daimyo_types::ids::OperationName;

/// Machine-readable reasons a revision is not `Ready` (§6.2).
pub mod reason {
    /// The image reference is not pinned to a digest.
    pub const IMAGE_NOT_DIGEST: &str = "ImageNotDigest";
    /// A JSON Schema does not compile.
    pub const SCHEMA_INVALID: &str = "SchemaInvalid";
    /// The pinned config bundle version does not exist.
    pub const BUNDLE_VERSION_MISSING: &str = "BundleVersionMissing";
    /// Two operations share a name.
    pub const DUPLICATE_OPERATION: &str = "DuplicateOperation";
    /// A `configmap://` schema reference could not be resolved.
    pub const SCHEMA_REF_MISSING: &str = "SchemaRefMissing";
    /// No passing attestation exists for the revision's image digest and contract.
    pub const ATTESTATION_MISSING: &str = "AttestationMissing";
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
        }
    }
}

/// Resolves `configmap://<name>/<key>` schema references (P3).
///
/// Implementations look the reference up in one namespace; the compiler does
/// not know whether that namespace is a cluster or a test map.
#[async_trait]
pub trait SchemaResolver: Send + Sync {
    /// Returns the JSON Schema stored at `configmap://<name>/<key>`.
    ///
    /// `Ok(None)` means the ConfigMap or key does not exist.
    async fn resolve(&self, name: &str, key: &str) -> Result<Option<Value>, SchemaResolveError>;
}

/// A failure talking to the schema source, distinct from a missing reference.
#[derive(Debug, thiserror::Error)]
pub enum SchemaResolveError {
    /// The ConfigMap API call failed.
    #[error("reading configmap {name}/{key}: {source}")]
    Kube {
        /// ConfigMap name.
        name: String,
        /// Key inside the ConfigMap.
        key: String,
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

/// Resolves schema refs from ConfigMaps in one namespace (P3).
pub struct KubeConfigMapSchemas {
    api: Api<ConfigMap>,
}

impl KubeConfigMapSchemas {
    /// Resolves against ConfigMaps in `namespace`, the agent's `org-<org>`.
    pub fn new(client: kube::Client, namespace: &str) -> Self {
        Self {
            api: Api::namespaced(client, namespace),
        }
    }
}

#[async_trait]
impl SchemaResolver for KubeConfigMapSchemas {
    async fn resolve(&self, name: &str, key: &str) -> Result<Option<Value>, SchemaResolveError> {
        let map = match self.api.get(name).await {
            Ok(map) => map,
            Err(kube::Error::Api(err)) if err.code == 404 => return Ok(None),
            Err(source) => {
                return Err(SchemaResolveError::Kube {
                    name: name.to_owned(),
                    key: key.to_owned(),
                    source,
                });
            }
        };
        let Some(raw) = map.data.as_ref().and_then(|data| data.get(key)) else {
            return Ok(None);
        };
        match serde_json::from_str(raw) {
            Ok(value) => Ok(Some(value)),
            Err(source) => Err(SchemaResolveError::NotJson {
                name: name.to_owned(),
                key: key.to_owned(),
                source,
            }),
        }
    }
}

/// An in-memory schema source for tests and for callers that already hold the maps.
#[derive(Clone, Debug, Default)]
pub struct InMemorySchemas {
    maps: BTreeMap<(String, String), Value>,
}

impl InMemorySchemas {
    /// An empty resolver; every reference resolves to missing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores the schema at `configmap://<name>/<key>`.
    pub fn insert(&mut self, name: impl Into<String>, key: impl Into<String>, schema: Value) {
        self.maps.insert((name.into(), key.into()), schema);
    }
}

#[async_trait]
impl SchemaResolver for InMemorySchemas {
    async fn resolve(&self, name: &str, key: &str) -> Result<Option<Value>, SchemaResolveError> {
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
    /// Image reference, a digest once the revision is ready.
    pub image: String,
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
    /// The bundle version this revision was compiled from.
    pub config: ConfigRef,
    /// The resolved bundle contents.
    pub config_contents: Value,
    /// SHA-256 hex of the canonical JSON of the fields above.
    pub content_hash: String,
}

/// Compiles `agent` against `bundle_contents` (§6.2).
///
/// Pure aside from schema lookups. `Ok` is a ready revision; `Err` is the
/// `Compiled`/`Ready` conditions that explain why it is not, one per failure.
/// A resolver error is reported as `SchemaRefMissing` rather than panicking.
pub async fn compile_revision(
    agent: &AgentSpec,
    bundle_contents: Option<&Value>,
    schemas: &dyn SchemaResolver,
) -> Result<CompiledRevision, Vec<Condition>> {
    let mut conditions = Vec::new();

    if !is_digest_image(&agent.image) {
        conditions.push(not_ready(
            ConditionReason::ImageNotDigest,
            format!("image {:?} is not pinned to a sha256 digest", agent.image),
        ));
    }

    let Some(contents) = bundle_contents else {
        conditions.push(not_ready(
            ConditionReason::BundleVersionMissing,
            format!(
                "config bundle {} version {} does not exist",
                agent.config.bundle, agent.config.version
            ),
        ));
        return Err(conditions);
    };

    let mut seen = BTreeSet::new();
    for operation in &agent.operations {
        if !seen.insert(operation.name.as_str().to_owned()) {
            conditions.push(not_ready(
                ConditionReason::DuplicateOperation,
                format!("operation {} is declared more than once", operation.name),
            ));
        }
    }

    let mut operations = Vec::with_capacity(agent.operations.len());
    for operation in &agent.operations {
        match compile_operation(operation, schemas).await {
            Ok(compiled) => operations.push(compiled),
            Err(failed) => conditions.extend(failed),
        }
    }

    if !conditions.is_empty() {
        return Err(conditions);
    }

    Ok(seal(CompiledRevision {
        image: agent.image.clone(),
        contract: agent.contract.clone(),
        operations,
        resources: agent.resources.clone(),
        grants: agent.grants.clone(),
        sandboxes: agent.sandboxes.clone(),
        calls: agent.calls.clone(),
        config: agent.config.clone(),
        config_contents: contents.clone(),
        content_hash: String::new(),
    }))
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

async fn compile_operation(
    operation: &OperationSpec,
    schemas: &dyn SchemaResolver,
) -> Result<CompiledOperation, Vec<Condition>> {
    let mut conditions = Vec::new();
    let input =
        match resolve_schema(&operation.name, "input", &operation.input_schema, schemas).await {
            Ok(schema) => Some(schema),
            Err(condition) => {
                conditions.push(condition);
                None
            }
        };
    let output =
        match resolve_schema(&operation.name, "output", &operation.output_schema, schemas).await {
            Ok(schema) => Some(schema),
            Err(condition) => {
                conditions.push(condition);
                None
            }
        };
    if !conditions.is_empty() {
        return Err(conditions);
    }
    Ok(CompiledOperation {
        name: operation.name.clone(),
        input_schema: input.expect("both schemas resolved"),
        output_schema: output.expect("both schemas resolved"),
        deadline: operation.deadline,
    })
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

fn not_ready(reason: ConditionReason, message: String) -> Condition {
    Condition::new("Ready", "False", reason.as_str(), message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::crd::{ConfigRef, Resources};
    use daimyo_types::ids::{OperationName, ProjectName};
    use serde_json::json;

    const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn schema() -> Value {
        json!({"type": "object"})
    }

    fn agent(image: &str) -> AgentSpec {
        AgentSpec {
            project: ProjectName::new("marrow").unwrap(),
            description: None,
            contract: "v1".to_owned(),
            image: image.to_owned(),
            resources: Resources {
                cpu: "1".to_owned(),
                memory: "2Gi".to_owned(),
                workspace: "4Gi".to_owned(),
            },
            operations: vec![OperationSpec {
                name: OperationName::new("say").unwrap(),
                input_schema: SchemaRef::Inline(schema().into()),
                output_schema: SchemaRef::Inline(schema().into()),
                deadline: Some(Duration::parse("45m").unwrap()),
            }],
            config: ConfigRef {
                bundle: "marrow".to_owned(),
                version: 1,
            },
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            triggers: Vec::new(),
            endpoints: BTreeMap::new(),
            sessions: None,
        }
    }

    #[tokio::test]
    async fn tag_only_image_is_not_ready() {
        let failure = compile_revision(
            &agent("registry.example/marrow:latest"),
            Some(&json!({"prompt": "hi"})),
            &InMemorySchemas::new(),
        )
        .await
        .expect_err("tag image");
        assert!(
            failure
                .iter()
                .any(|c| c.reason == reason::IMAGE_NOT_DIGEST && c.status == "False"),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn bad_schema_is_schema_invalid() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].input_schema = SchemaRef::Inline(json!({"type": "nope"}).into());
        let failure = compile_revision(&agent, Some(&json!({})), &InMemorySchemas::new())
            .await
            .expect_err("bad schema");
        assert!(
            failure.iter().any(|c| c.reason == reason::SCHEMA_INVALID),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn same_inputs_hash_the_same() {
        let agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        let contents = json!({"prompt": "hi", "n": 1});
        let first = compile_revision(&agent, Some(&contents), &InMemorySchemas::new())
            .await
            .unwrap();
        let second = compile_revision(&agent, Some(&contents), &InMemorySchemas::new())
            .await
            .unwrap();
        assert_eq!(first.content_hash, second.content_hash);
        assert_eq!(first.content_hash.len(), 64);
    }

    #[tokio::test]
    async fn key_order_does_not_change_the_hash() {
        let agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        let first = compile_revision(
            &agent,
            Some(&json!({"b": 1, "a": {"d": 1, "c": 2}})),
            &InMemorySchemas::new(),
        )
        .await
        .unwrap();
        let second = compile_revision(
            &agent,
            Some(&json!({"a": {"c": 2, "d": 1}, "b": 1})),
            &InMemorySchemas::new(),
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
        )
        .await
        .expect_err("missing bundle");
        assert!(
            failure
                .iter()
                .any(|c| c.reason == reason::BUNDLE_VERSION_MISSING),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn duplicate_operation_is_reported() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations.push(agent.operations[0].clone());
        let failure = compile_revision(&agent, Some(&json!({})), &InMemorySchemas::new())
            .await
            .expect_err("duplicate");
        assert!(
            failure
                .iter()
                .any(|c| c.reason == reason::DUPLICATE_OPERATION),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn missing_configmap_ref_is_schema_ref_missing() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].input_schema = SchemaRef::Ref {
            r#ref: "configmap://schemas/say.input.json".to_owned(),
        };
        let failure = compile_revision(&agent, Some(&json!({})), &InMemorySchemas::new())
            .await
            .expect_err("missing ref");
        assert!(
            failure
                .iter()
                .any(|c| c.reason == reason::SCHEMA_REF_MISSING),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn configmap_ref_is_resolved_inline() {
        let mut agent = agent(&format!("registry.example/marrow@{DIGEST}"));
        agent.operations[0].input_schema = SchemaRef::Ref {
            r#ref: "configmap://schemas/say.input.json".to_owned(),
        };
        let mut schemas = InMemorySchemas::new();
        schemas.insert("schemas", "say.input.json", schema());
        let compiled = compile_revision(&agent, Some(&json!({})), &schemas)
            .await
            .unwrap();
        assert_eq!(compiled.operations[0].input_schema, schema());
    }
}
