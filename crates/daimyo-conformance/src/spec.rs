//! The conformance input: declared operations with schemas and sample inputs.
//!
//! The primary input is a conformance spec file (YAML or JSON) listing one
//! operation per entry. [`spec_from_agent_yaml`] builds that skeleton from an
//! Agent CR document instead; its schemas must be inline.

use std::collections::BTreeMap;

use daimyo_config::{CompiledOperation, render_harness_offline};
use daimyo_types::crd::{Agent, Resources, SchemaRef};
use daimyo_types::ids::OperationName;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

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
    /// Results the fake Daimyo API answers the agent's child calls with,
    /// keyed `<agent>.<operation>` (§13.7). A result here wins over a sample.
    #[serde(default)]
    pub call_results: BTreeMap<String, Value>,
    /// The operations the agent may call (its `calls`, §6.1), keyed
    /// `<agent>.<operation>`, each with the callee's output schema. `null`
    /// when the kit does not know the schema, so the call needs a
    /// `callResults` entry.
    #[serde(default)]
    pub calls: BTreeMap<String, Value>,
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

    /// Sets the result the fake Daimyo API answers `callee` with, replacing an
    /// earlier one. `callee` names `<agent>.<operation>`.
    pub fn set_call_result(&mut self, callee: &str, result: Value) -> Result<()> {
        match callee.split_once('.') {
            Some((agent, operation)) if !agent.is_empty() && !operation.is_empty() => {
                self.call_results.insert(callee.to_owned(), result);
                Ok(())
            }
            _ => Err(Error::Spec(format!(
                "a call result names <agent>.<operation>, not {callee:?}"
            ))),
        }
    }

    /// The answers the fake Daimyo API serves to the agent's child calls,
    /// keyed `<agent>.<operation>`: each `callResults` entry, then a sample for
    /// each declared callee whose output schema the kit can sample. A callee
    /// with neither is absent, and the fake refuses its calls.
    pub fn call_answers(&self) -> BTreeMap<String, Value> {
        let mut answers = self.call_results.clone();
        for (callee, schema) in &self.calls {
            if answers.contains_key(callee) {
                continue;
            }
            if let Some(sample) = sample_for(schema) {
                answers.insert(callee.clone(), sample);
            }
        }
        answers
    }

    /// The declared callees the kit cannot answer: no `callResults` entry and
    /// no schema it can sample.
    pub fn unanswered_calls(&self) -> Vec<String> {
        let answers = self.call_answers();
        self.calls
            .keys()
            .filter(|callee| !answers.contains_key(*callee))
            .cloned()
            .collect()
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
/// calls: { echo.say: { type: object, required: [echo] } }  # optional: callees and output schemas
/// callResults: { echo.say: { echo: { text: x } } }          # optional: canned child-call results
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
/// offline kit, so they are an error. A harness agent's `configBundle` is the
/// harness config the launcher would mount (`{"harness": {…}}`, §6.3),
/// rendered from the CR; bundle skills and `configmap://` prompts likewise
/// need sources the kit does not have, so they are an error too. Its
/// operations carry the harness defaults (§6.3).
///
/// The CR's `spec.resources` become the spec's resources (the task-pod
/// defaults when it omits them), so a kubernetes run declares them.
pub fn spec_from_agent_yaml(yaml: &str) -> Result<ConformanceSpec> {
    // Kubernetes submits YAML as JSON; decode grant enums in that same wire format.
    let document: Value = serde_yaml::from_str(yaml)
        .map_err(|error| Error::Spec(format!("not an Agent CR: {error}")))?;
    let agent: Agent = serde_json::from_value(document)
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
    let config_bundle = match &agent.spec.harness {
        None => empty_object(),
        Some(harness) => {
            let compiled: Vec<CompiledOperation> = served
                .iter()
                .zip(&operations)
                .map(|(operation, expected)| CompiledOperation {
                    name: expected.name.clone(),
                    input_schema: expected.input_schema.clone(),
                    output_schema: expected.output_schema.clone(),
                    deadline: operation.deadline,
                })
                .collect();
            render_harness_offline(&agent.spec, harness, &compiled).map_err(|conditions| {
                Error::Spec(format!(
                    "the harness config cannot be rendered offline: {}",
                    conditions
                        .iter()
                        .map(|condition| condition.message.as_str())
                        .collect::<Vec<_>>()
                        .join("; ")
                ))
            })?
        }
    };
    Ok(ConformanceSpec {
        operations,
        config_bundle,
        resources: agent.spec.resources,
        call_results: BTreeMap::new(),
        calls: agent
            .spec
            .calls
            .iter()
            .map(|callee| (callee.clone(), Value::Null))
            .collect(),
    })
}

/// A value the callee's output schema accepts, or `None` when the kit cannot
/// sample one: the schema is unknown (`null`), uses a construct [`sample`]
/// does not build, or its sample fails validation.
fn sample_for(schema: &Value) -> Option<Value> {
    if schema.is_null() {
        return None;
    }
    let value = sample(schema)?;
    let validator = jsonschema::validator_for(schema).ok()?;
    validator.is_valid(&value).then_some(value)
}

/// A minimal value of `schema`: its `const` or `default`, its first `enum`
/// entry, the first `oneOf`/`anyOf` branch that samples, or else the smallest
/// value of its type. [`sample_for`] validates what this builds.
fn sample(schema: &Value) -> Option<Value> {
    let map = match schema {
        Value::Bool(true) => return Some(Value::Null),
        Value::Object(map) => map,
        _ => return None,
    };
    for key in ["const", "default"] {
        if let Some(value) = map.get(key) {
            return Some(value.clone());
        }
    }
    if let Some(Value::Array(options)) = map.get("enum") {
        return options.first().cloned();
    }
    for key in ["oneOf", "anyOf"] {
        if let Some(Value::Array(branches)) = map.get(key) {
            return branches.iter().find_map(sample);
        }
    }
    match map.get("type") {
        Some(Value::String(kind)) => sample_of_type(kind, map),
        Some(Value::Array(kinds)) => kinds
            .iter()
            .filter_map(Value::as_str)
            .find_map(|kind| sample_of_type(kind, map)),
        Some(_) => None,
        None => Some(Value::Null),
    }
}

/// The smallest value of JSON type `kind` that `map` describes.
fn sample_of_type(kind: &str, map: &Map<String, Value>) -> Option<Value> {
    Some(match kind {
        "null" => Value::Null,
        "boolean" => Value::Bool(false),
        "integer" => Value::from(map.get("minimum").and_then(Value::as_i64).unwrap_or(0)),
        "number" => Value::from(map.get("minimum").and_then(Value::as_f64).unwrap_or(0.0)),
        "string" => {
            let length = map.get("minLength").and_then(Value::as_u64).unwrap_or(0);
            Value::String("x".repeat(usize::try_from(length).ok()?))
        }
        "array" => {
            let count = map.get("minItems").and_then(Value::as_u64).unwrap_or(0);
            let item = match map.get("items") {
                Some(items) => sample(items)?,
                None => Value::Null,
            };
            Value::Array(vec![item; usize::try_from(count).ok()?])
        }
        "object" => {
            let properties = map.get("properties").and_then(Value::as_object);
            let required = map
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str);
            let mut object = Map::new();
            for name in required {
                let value = match properties.and_then(|properties| properties.get(name)) {
                    Some(schema) => sample(schema)?,
                    None => Value::Null,
                };
                object.insert(name.to_owned(), value);
            }
            Value::Object(object)
        }
        _ => return None,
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
                requests: None,
            }
        );
    }

    #[test]
    fn a_harness_agent_cr_carries_the_rendered_harness_config() {
        let yaml = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: design
spec:
  project: ivy
  harness:
    kind: claude-code
    image: registry.example/ivy@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
    model: moira/strong
    systemPrompt: You design products.
    tools: { bash: true, files: true, web: false }
    maxTurns: 200
  grants:
    - name: models
      model: { models: [moira/strong], budgetUsd: 5 }
    - name: deskplane
      http:
        baseUrl: https://deskplane.example
        pathPrefixes: [/api/sessions]
        auth: { taskToken: { audience: deskplane } }
    - name: browser-tunnel
      tunnel:
        url: wss://deskplane.example/api/tunnel
        ports: [4173]
        auth: { taskToken: { audience: deskplane } }
"#;
        let spec = spec_from_agent_yaml(yaml).expect("the harness CR builds a spec");
        assert_eq!(spec.operations.len(), 1);
        assert_eq!(spec.operations[0].name.as_str(), "ask");
        let harness = &spec.config_bundle["harness"];
        assert_eq!(harness["kind"], "claude-code");
        assert_eq!(harness["model"], "moira/strong");
        assert_eq!(harness["systemPrompt"], "You design products.");
        assert_eq!(harness["tools"]["web"], false);
        assert_eq!(harness["maxTurns"], 200);
        assert_eq!(harness["operations"][0]["name"], "ask");
    }

    #[test]
    fn a_harness_agent_cr_with_bundle_skills_is_refused_offline() {
        let yaml = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: design
spec:
  project: ivy
  harness:
    kind: claude-code
    image: registry.example/ivy@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
    model: moira/strong
    skills: [product-design]
  grants:
    - name: models
      model: { models: [moira/strong], budgetUsd: 5 }
"#;
        let error = spec_from_agent_yaml(yaml).expect_err("skills need the bundle");
        assert!(
            error.to_string().contains("not available offline"),
            "{error}"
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

    const CALLER: &str = r#"
operations: []
calls:
  echo.say:
    type: object
    required: [echo]
    properties:
      echo: { type: object }
"#;

    #[test]
    fn a_callee_schema_yields_a_sample_that_a_call_result_overrides() {
        let mut spec = ConformanceSpec::from_yaml_str(CALLER).unwrap();
        assert_eq!(
            spec.call_answers()["echo.say"],
            serde_json::json!({"echo": {}})
        );
        assert!(spec.unanswered_calls().is_empty());
        spec.set_call_result("echo.say", serde_json::json!({"echo": {"text": "x"}}))
            .unwrap();
        assert_eq!(
            spec.call_answers()["echo.say"],
            serde_json::json!({"echo": {"text": "x"}})
        );
    }

    #[test]
    fn a_declared_callee_without_a_schema_is_unanswered_until_given_a_result() {
        let mut spec =
            ConformanceSpec::from_yaml_str("operations: []\ncalls:\n  echo.say: null\n").unwrap();
        assert_eq!(spec.unanswered_calls(), ["echo.say"]);
        assert!(spec.call_answers().is_empty());
        spec.set_call_result("echo.say", serde_json::json!({"echo": {}}))
            .unwrap();
        assert!(spec.unanswered_calls().is_empty());
    }

    #[test]
    fn a_call_result_names_an_agent_and_an_operation() {
        let mut spec = ConformanceSpec::from_yaml_str("operations: []\n").unwrap();
        for callee in ["echo", ".say", "echo."] {
            assert!(spec.set_call_result(callee, serde_json::json!({})).is_err());
        }
        spec.set_call_result("echo.say", serde_json::json!({}))
            .unwrap();
        assert!(spec.call_answers().contains_key("echo.say"));
    }

    #[test]
    fn an_agent_cr_lists_its_callees_without_schemas() {
        let yaml = r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata: { name: caller }
spec:
  project: marrow
  image: registry.example/caller@sha256:0123
  calls: [echo.say]
  operations:
    - name: relay
      inputSchema: { type: object }
      outputSchema: { type: object }
"#;
        let spec = spec_from_agent_yaml(yaml).unwrap();
        assert_eq!(spec.calls["echo.say"], Value::Null);
        assert_eq!(spec.unanswered_calls(), ["echo.say"]);
    }

    #[test]
    fn samples_follow_const_enum_bounds_and_required_properties() {
        assert_eq!(
            sample_for(&serde_json::json!({"const": 7})),
            Some(serde_json::json!(7))
        );
        assert_eq!(
            sample_for(&serde_json::json!({"enum": ["a", "b"]})),
            Some(serde_json::json!("a"))
        );
        assert_eq!(
            sample_for(&serde_json::json!({"type": "integer", "minimum": 3})),
            Some(serde_json::json!(3))
        );
        assert_eq!(
            sample_for(
                &serde_json::json!({"type": "array", "items": {"type": "string"}, "minItems": 2})
            ),
            Some(serde_json::json!(["", ""]))
        );
        assert_eq!(
            sample_for(&serde_json::json!({"type": "string", "minLength": 2})),
            Some(serde_json::json!("xx"))
        );
        // Schemas the kit cannot sample are not answered.
        assert_eq!(
            sample_for(
                &serde_json::json!({"type": "object", "required": ["a"], "properties": {"a": false}})
            ),
            None
        );
        assert_eq!(
            sample_for(&serde_json::json!({"type": "string", "pattern": "^[0-9]+$"})),
            None
        );
        assert_eq!(sample_for(&Value::Null), None);
    }
}
