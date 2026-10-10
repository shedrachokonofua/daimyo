//! The conformance input: declared operations with schemas and sample inputs.
//!
//! The primary input is a conformance spec file (YAML or JSON) listing one
//! operation per entry. [`spec_from_agent_yaml`] builds that skeleton from an
//! Agent CR document instead; its schemas must be inline.

use daimyo_types::crd::{Agent, Resources, SchemaRef};
use daimyo_types::ids::OperationName;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};

/// One operation the kit exercises against the agent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpectedOperation {
    /// Operation name; must match an agent card skill id.
    pub name: OperationName,
    /// The inline JSON Schema for operation inputs.
    pub input_schema: Value,
    /// The inline JSON Schema for operation results.
    pub output_schema: Value,
    /// Input for the `message/stream` check; `{}` when omitted.
    #[serde(default)]
    pub sample_input: Value,
    /// Long-running input for the cancel/status/resubscribe flow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_input: Option<Value>,
}

/// Everything the kit checks an agent against.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConformanceSpec {
    /// The declared operations; card skills must match these names.
    pub operations: Vec<ExpectedOperation>,
    /// Config bundle mounted at `/run/config/bundle.json` (§13.3). A
    /// `conformance.cancelInput` object maps operation names to long-running
    /// inputs, for operations whose schema has no long-running hint.
    #[serde(default = "empty_object")]
    pub config_bundle: Value,
    /// Container resources for runtimes that place the agent: the
    /// kubernetes pod's agent cpu/memory and `/workspace` emptyDir size. The
    /// Agent CR's `spec.resources` when the spec came from a CR, else the
    /// task-pod defaults (1 CPU, 2Gi memory, 2Gi workspace).
    #[serde(default)]
    pub resources: Resources,
}

/// An empty JSON object: the bundle default.
fn empty_object() -> Value {
    Value::Object(Default::default())
}

impl ConformanceSpec {
    /// Parses a spec from YAML text.
    pub fn from_yaml_str(yaml: &str) -> Result<Self> {
        serde_yaml::from_str(yaml).map_err(|error| Error::Spec(error.to_string()))
    }

    /// Parses a spec from JSON text.
    pub fn from_json_str(json: &str) -> Result<Self> {
        serde_json::from_str(json).map_err(|error| Error::Spec(error.to_string()))
    }

    /// The bundle as an object (`{}` when the spec omitted it).
    pub fn bundle_object(&self) -> &serde_json::Map<String, Value> {
        static EMPTY: std::sync::LazyLock<serde_json::Map<String, Value>> =
            std::sync::LazyLock::new(Default::default);
        self.config_bundle.as_object().unwrap_or(&EMPTY)
    }

    /// The long-running input for `operation`: the spec's `cancelInput`, else
    /// `config_bundle.conformance.cancelInput[operation]`.
    pub fn cancel_input_for(&self, operation: &str) -> Option<Value> {
        if let Some(input) = self
            .operations
            .iter()
            .find(|op| op.name.as_str() == operation)
            .and_then(|op| op.cancel_input.clone())
        {
            return Some(input);
        }
        self.bundle_object()
            .get("conformance")?
            .get("cancelInput")?
            .get(operation)
            .filter(|input| !input.is_null())
            .cloned()
    }

    /// The sample input for `operation`: the spec's `sampleInput`, else `{}`.
    pub fn sample_input_for(&self, operation: &ExpectedOperation) -> Value {
        if operation.sample_input.is_null() {
            return serde_json::json!({});
        }
        operation.sample_input.clone()
    }
}

impl ConformanceSpec {
    /// Sets `operation`'s sample input (`sample`) or cancel input, replacing
    /// what the spec declared. An unknown operation is an error.
    pub fn set_input(&mut self, operation: &str, input: Value, sample: bool) -> Result<()> {
        let Some(declared) = self
            .operations
            .iter_mut()
            .find(|op| op.name.as_str() == operation)
        else {
            return Err(Error::Spec(format!(
                "the spec declares no operation {operation}"
            )));
        };
        if sample {
            declared.sample_input = input;
        } else {
            declared.cancel_input = Some(input);
        }
        Ok(())
    }
}

/// Reads a conformance spec file or an Agent CR (YAML or JSON).
///
/// A document with `kind` is an Agent CR ([`spec_from_agent_yaml`]); any
/// other document is a conformance spec:
///
/// ```yaml
/// operations:
///   - name: ask                    # the operation (card skill id)
///     inputSchema: { type: object, required: [prompt] }
///     outputSchema: { type: object }
///     sampleInput: { prompt: hello }  # optional, `{}` when omitted
///     cancelInput: { prompt: wait }   # optional long-running input
/// configBundle: {}                 # optional, mounted at /run/config/bundle.json
/// resources: { cpu: "1", memory: 2Gi, workspace: 2Gi }  # optional; task-pod defaults
/// ```
pub fn spec_from_yaml(text: &str) -> Result<ConformanceSpec> {
    let document: serde_yaml::Value =
        serde_yaml::from_str(text).map_err(|error| Error::Spec(error.to_string()))?;
    if document.get("kind").is_some() {
        spec_from_agent_yaml(text)
    } else {
        ConformanceSpec::from_yaml_str(text)
            .map_err(|error| Error::Spec(format!("not a conformance spec: {error}")))
    }
}

/// Builds a spec from an Agent CR document (YAML), e.g. `kind: Agent`.
///
/// Schemas must be inline: `configmap://` references cannot be resolved by an
/// offline kit, so they are an error. A harness agent's operations carry the
/// harness defaults (§6.3), so its CR checks the harness image directly.
///
/// The CR's `spec.resources` become the spec's resources (the task-pod
/// defaults when it omits them), so a kubernetes run declares them.
pub fn spec_from_agent_yaml(yaml: &str) -> Result<ConformanceSpec> {
    let agent: Agent = serde_yaml::from_str(yaml)
        .map_err(|error| Error::Spec(format!("not an Agent CR: {error}")))?;
    let served = agent.spec.served_operations();
    let mut operations = Vec::with_capacity(served.len());
    for operation in &served {
        operations.push(ExpectedOperation {
            name: operation.name.clone(),
            input_schema: inline(
                operation.input_schema.as_ref(),
                &operation.name,
                "inputSchema",
            )?,
            output_schema: inline(
                operation.output_schema.as_ref(),
                &operation.name,
                "outputSchema",
            )?,
            sample_input: Value::Null,
            cancel_input: None,
        });
    }
    Ok(ConformanceSpec {
        operations,
        config_bundle: empty_object(),
        resources: agent.spec.resources,
    })
}

/// Resolves one schema: inline only, references and absent schemas are an error.
fn inline(schema: Option<&SchemaRef>, name: &OperationName, field: &str) -> Result<Value> {
    let Some(schema) = schema else {
        return Err(Error::Spec(format!("operation {name} declares no {field}")));
    };
    schema.inline().cloned().ok_or_else(|| {
        Error::Spec(format!(
            "operation {name} uses a configmap schema for {field}; inline the schema for conformance"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spec_file_and_an_agent_cr_both_load() {
        let spec = spec_from_yaml(SPEC).expect("a conformance spec file loads");
        assert_eq!(
            spec.operations[0].sample_input,
            serde_json::json!({"text": "hello"})
        );
        let cr = "kind: Agent\napiVersion: daimyo.shdr.ch/v1alpha1\nmetadata: { name: echo }\n";
        let error = spec_from_yaml(cr).expect_err("a broken CR is an error");
        assert!(error.to_string().contains("not an Agent CR"), "{error}");
    }

    #[test]
    fn set_input_overrides_sample_and_cancel_inputs() {
        let mut spec = ConformanceSpec::from_yaml_str(SPEC).unwrap();
        spec.set_input("blocked", serde_json::json!({"prompt": "hi"}), true)
            .unwrap();
        spec.set_input("blocked", serde_json::json!({"prompt": "wait"}), false)
            .unwrap();
        assert_eq!(
            spec.operations[1].sample_input,
            serde_json::json!({"prompt": "hi"})
        );
        assert_eq!(
            spec.cancel_input_for("blocked"),
            Some(serde_json::json!({"prompt": "wait"}))
        );
        assert!(spec.set_input("missing", Value::Null, true).is_err());
    }

    const SPEC: &str = r#"
operations:
  - name: say
    inputSchema: { type: object }
    outputSchema: { type: object }
    sampleInput: { text: hello }
    cancelInput: { sleepMs: 30000 }
  - name: blocked
    inputSchema: true
    outputSchema: { type: object }
configBundle:
  conformance:
    cancelInput:
      blocked: { stallMs: 60000 }
"#;

    #[test]
    fn the_spec_parses_with_sample_and_cancel_inputs() {
        let spec = ConformanceSpec::from_yaml_str(SPEC).unwrap();
        assert_eq!(spec.operations.len(), 2);
        let say = &spec.operations[0];
        assert_eq!(say.name.as_str(), "say");
        assert_eq!(say.sample_input, serde_json::json!({"text": "hello"}));
        assert_eq!(
            say.cancel_input,
            Some(serde_json::json!({"sleepMs": 30000}))
        );
        assert_eq!(
            spec.cancel_input_for("say"),
            Some(serde_json::json!({"sleepMs": 30000}))
        );
        assert_eq!(
            spec.cancel_input_for("blocked"),
            Some(serde_json::json!({"stallMs": 60000}))
        );
        assert_eq!(spec.cancel_input_for("missing"), None);
        assert_eq!(spec.resources, Resources::default());
    }

    #[test]
    fn omitted_inputs_default_to_null_and_an_empty_bundle() {
        let spec = ConformanceSpec::from_json_str(r#"{"operations": []}"#).unwrap();
        assert!(spec.config_bundle.is_object());
        let spec = ConformanceSpec::from_json_str(
            r#"{"operations": [{"name": "say", "inputSchema": {}, "outputSchema": {}}]}"#,
        )
        .unwrap();
        assert_eq!(spec.operations[0].sample_input, Value::Null);
        assert_eq!(spec.operations[0].cancel_input, None);
    }

    #[test]
    fn the_agent_cr_skeleton_carries_inline_schemas() {
        let yaml = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: echo
spec:
  project: marrow
  contract: v1
  image: registry.example/echo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  resources: { cpu: "1", memory: 2Gi, workspace: 4Gi }
  operations:
    - name: say
      inputSchema: { type: object }
      outputSchema: { type: object }
  config: { bundle: echo-config, version: 1 }
"#;
        let spec = spec_from_agent_yaml(yaml).unwrap();
        assert_eq!(spec.operations.len(), 1);
        assert_eq!(
            spec.operations[0].input_schema,
            serde_json::json!({"type": "object"})
        );
        assert_eq!(spec.operations[0].sample_input, Value::Null);
        assert_eq!(
            spec.resources,
            Resources {
                cpu: "1".to_owned(),
                memory: "2Gi".to_owned(),
                workspace: "4Gi".to_owned(),
            }
        );
    }

    #[test]
    fn configmap_schema_refs_are_an_error() {
        let yaml = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: echo
spec:
  project: marrow
  contract: v1
  image: registry.example/echo@sha256:0123
  resources: { cpu: "1", memory: 2Gi, workspace: 4Gi }
  operations:
    - name: say
      inputSchema: { $ref: "configmap://schemas/say.input.json" }
      outputSchema: { type: object }
  config: { bundle: echo-config, version: 1 }
"#;
        let error = spec_from_agent_yaml(yaml).unwrap_err();
        assert!(error.to_string().contains("configmap"));
    }
}
