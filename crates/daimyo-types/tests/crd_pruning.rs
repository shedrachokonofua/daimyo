//! Every Daimyo resource in `deploy/examples` and `deploy/e2e` survives the
//! apiserver's structural pruning intact.
//!
//! The apiserver prunes each custom resource against its CRD's
//! `openAPIV3Schema` before storing it: a field not declared in `properties`
//! (and not covered by `additionalProperties` or
//! `x-kubernetes-preserve-unknown-fields`) is dropped, and with strict field
//! validation (`kubectl`'s default) the request is rejected outright. A CRD
//! whose schema leaves out a field the controller reads therefore makes the
//! resource unusable, while every Rust-side test still passes.
//!
//! This test replays that pruning on each example against the chart's
//! committed CRDs, asserts nothing was dropped, and asserts the pruned spec
//! deserializes to the same value as the original. It also asserts the
//! committed CRDs match what `daimyo-types` generates, so the chart cannot
//! drift from the types.

use std::fmt::Debug;
use std::path::{Path, PathBuf};

use daimyo_types::crd::{
    Agent, AgentSpec, AgentStep, ApprovalStep, CallStep, ConfigBundle, ConfigBundleSpec, Duration,
    FreeformJson, LoopStep, MapStep, Org, OrgSpec, ParallelStep, Policy, PolicySpec, Project,
    ProjectSpec, RevisionRef, SandboxClass, SandboxClassSpec, Schedule, ScheduleResourceSpec,
    StepBackoff, StepKind, StepRetry, SwarmStep, SwarmStepMember, TimerStep, WaitEventStep,
    Workflow, WorkflowCallStep, WorkflowSpec, WorkflowStep,
};
use kube::CustomResourceExt;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

const GROUP: &str = "daimyo.shdr.ch";

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The placeholders `scripts/e2e-aether.sh` substitutes into `deploy/e2e`,
/// with values of the shape it renders.
const E2E_PLACEHOLDERS: [(&str, &str); 4] = [
    ("E2E_ISSUER", "http://test-issuer.daimyo-e2e.svc:8080"),
    ("E2E_ORG", "e2etest"),
    ("E2E_INSTANCE", "daimyo-e2e"),
    (
        "E2E_AGENT_IMAGE",
        "registry.example/echo-agent@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    ),
];

/// Every YAML document in the `*.yaml` files directly under `dir`, rendered
/// with [`E2E_PLACEHOLDERS`], with the file it came from.
fn documents(dir: &Path) -> Vec<(String, Value)> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("reading {}: {err}", dir.display()))
        .map(|entry| entry.expect("directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "yaml"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for file in files {
        let mut text = std::fs::read_to_string(&file).expect("example readable");
        for (placeholder, value) in E2E_PLACEHOLDERS {
            text = text.replace(placeholder, value);
        }
        for document in serde_yaml::Deserializer::from_str(&text) {
            let value = Value::deserialize(document)
                .unwrap_or_else(|err| panic!("{}: invalid YAML: {err}", file.display()));
            if !value.is_null() {
                out.push((file.display().to_string(), value));
            }
        }
    }
    out
}

/// The chart's committed CRDs, keyed by kind.
fn chart_crds() -> Vec<(String, Value)> {
    documents(&repo_root().join("deploy/helm/daimyo/crds"))
        .into_iter()
        .map(|(_, crd)| {
            let kind = crd["spec"]["names"]["kind"]
                .as_str()
                .expect("CRD names a kind")
                .to_owned();
            (kind, crd)
        })
        .collect()
}

/// Kubernetes structural pruning plus the type checks the apiserver applies.
///
/// Records every dropped field in `dropped` and every schema violation in
/// `errors`, both as JSON paths.
struct Pruner {
    dropped: Vec<String>,
    errors: Vec<String>,
}

impl Pruner {
    fn prune(&mut self, value: &mut Value, schema: &Value, path: &str) {
        self.check_type(value, schema, path);
        if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
            && !allowed.contains(value)
        {
            self.errors
                .push(format!("{path}: {value} is not one of {allowed:?}"));
        }
        let preserve = schema
            .get("x-kubernetes-preserve-unknown-fields")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        match value {
            Value::Object(fields) => self.prune_object(fields, schema, preserve, path),
            Value::Array(items) => {
                if let Some(item_schema) = schema.get("items") {
                    for (index, item) in items.iter_mut().enumerate() {
                        self.prune(item, item_schema, &format!("{path}[{index}]"));
                    }
                }
            }
            _ => {}
        }
    }

    fn prune_object(
        &mut self,
        fields: &mut Map<String, Value>,
        schema: &Value,
        preserve: bool,
        path: &str,
    ) {
        let properties = schema.get("properties").and_then(Value::as_object);
        let additional = schema
            .get("additionalProperties")
            .filter(|additional| additional.is_object());
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for name in required.iter().filter_map(Value::as_str) {
                if !fields.contains_key(name) {
                    self.errors
                        .push(format!("{path}.{name}: required field is missing"));
                }
            }
        }
        let keys: Vec<String> = fields.keys().cloned().collect();
        for key in keys {
            let child_path = format!("{path}.{key}");
            let child_schema = properties
                .and_then(|properties| properties.get(&key))
                .or(additional);
            match child_schema {
                Some(child_schema) => {
                    let nullable = child_schema
                        .get("nullable")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if fields[&key].is_null() && !nullable {
                        // The apiserver prunes nulls of non-nullable fields.
                        fields.remove(&key);
                        continue;
                    }
                    let child = fields.get_mut(&key).expect("key present");
                    self.prune(child, child_schema, &child_path);
                }
                None if preserve => {}
                None => {
                    fields.remove(&key);
                    self.dropped.push(child_path);
                }
            }
        }
    }

    fn check_type(&mut self, value: &Value, schema: &Value, path: &str) {
        if schema
            .get("x-kubernetes-int-or-string")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            if !(value.is_string() || value.is_i64() || value.is_u64()) {
                self.errors
                    .push(format!("{path}: {value} is neither integer nor string"));
            }
            return;
        }
        let Some(expected) = schema.get("type").and_then(Value::as_str) else {
            return;
        };
        let matches = match expected {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "integer" => value.is_i64() || value.is_u64(),
            "number" => value.is_number(),
            other => panic!("{path}: unknown schema type {other}"),
        };
        if !matches {
            self.errors
                .push(format!("{path}: {value} is not of type {expected}"));
        }
    }
}

/// Prunes `spec` against `spec_schema` and deserializes both copies as `S`.
fn check_spec<S>(spec: &Value, spec_schema: &Value) -> Result<(), String>
where
    S: DeserializeOwned + PartialEq + Debug,
{
    let original: S = serde_json::from_value(spec.clone())
        .map_err(|err| format!("spec does not parse: {err}"))?;
    let mut pruned = spec.clone();
    let mut pruner = Pruner {
        dropped: Vec::new(),
        errors: Vec::new(),
    };
    pruner.prune(&mut pruned, spec_schema, "spec");
    let mut problems = Vec::new();
    if !pruner.dropped.is_empty() {
        problems.push(format!("pruning drops {:?}", pruner.dropped));
    }
    if !pruner.errors.is_empty() {
        problems.push(format!("schema violations {:?}", pruner.errors));
    }
    match serde_json::from_value::<S>(pruned) {
        Ok(after) if after == original => {}
        Ok(after) => problems.push(format!(
            "pruned spec differs:\n  before: {original:?}\n  after:  {after:?}"
        )),
        Err(err) => problems.push(format!("pruned spec does not parse: {err}")),
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

/// The served schema of `version` in `crd`.
fn version_schema<'a>(crd: &'a Value, version: &str) -> Option<&'a Value> {
    crd["spec"]["versions"]
        .as_array()?
        .iter()
        .find(|entry| entry["name"] == version)
        .map(|entry| &entry["schema"]["openAPIV3Schema"])
}

#[test]
fn examples_survive_structural_pruning() {
    let crds = chart_crds();
    let root = repo_root();
    let mut checked = 0;
    let mut failures = Vec::new();
    for dir in ["deploy/examples", "deploy/e2e"] {
        for (file, document) in documents(&root.join(dir)) {
            let api_version = document["apiVersion"].as_str().unwrap_or_default();
            let Some(version) = api_version
                .strip_prefix(GROUP)
                .and_then(|rest| rest.strip_prefix('/'))
            else {
                continue;
            };
            let kind = document["kind"].as_str().expect("resource has a kind");
            let name = document["metadata"]["name"].as_str().unwrap_or("?");
            let label = format!("{file}: {kind}/{name}");
            let Some(schema) = crds
                .iter()
                .find(|(crd_kind, _)| crd_kind == kind)
                .and_then(|(_, crd)| version_schema(crd, version))
            else {
                failures.push(format!("{label}: no CRD serves {api_version} {kind}"));
                continue;
            };
            let spec = &document["spec"];
            let spec_schema = &schema["properties"]["spec"];
            let result = match kind {
                "Org" => check_spec::<OrgSpec>(spec, spec_schema),
                "Project" => check_spec::<ProjectSpec>(spec, spec_schema),
                "Agent" => check_spec::<AgentSpec>(spec, spec_schema),
                "ConfigBundle" => check_spec::<ConfigBundleSpec>(spec, spec_schema),
                "SandboxClass" => check_spec::<SandboxClassSpec>(spec, spec_schema),
                "Workflow" => check_spec::<WorkflowSpec>(spec, spec_schema),
                "Policy" => check_spec::<PolicySpec>(spec, spec_schema),
                "Schedule" => check_spec::<ScheduleResourceSpec>(spec, spec_schema),
                other => Err(format!("unknown Daimyo kind {other}")),
            };
            checked += 1;
            if let Err(problem) = result {
                failures.push(format!("{label}: {problem}"));
            }
        }
    }
    assert!(checked > 0, "no Daimyo resources found in the examples");
    assert!(
        failures.is_empty(),
        "{} of {checked} resources do not survive pruning:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn chart_crds_match_the_generated_crds() {
    let committed = chart_crds();
    let generated = [
        Org::crd(),
        Project::crd(),
        Agent::crd(),
        ConfigBundle::crd(),
        SandboxClass::crd(),
        Workflow::crd(),
        Policy::crd(),
        Schedule::crd(),
    ];
    assert_eq!(committed.len(), generated.len(), "one chart file per CRD");
    for crd in generated {
        let kind = crd.spec.names.kind.clone();
        let generated = serde_json::to_value(&crd).expect("CRD serializes");
        let (_, committed) = committed
            .iter()
            .find(|(committed_kind, _)| *committed_kind == kind)
            .unwrap_or_else(|| panic!("the chart has no {kind} CRD"));
        assert!(
            *committed == generated,
            "deploy/helm/daimyo/crds is stale for {kind}; regenerate it with \
             `cargo run -q -p daimyo-types --example crds`"
        );
    }
}

#[test]
fn trust_and_external_host_policy_survive_structural_pruning() {
    let crds = chart_crds();
    let spec_schema = |kind: &str| {
        let (_, crd) = crds
            .iter()
            .find(|(name, _)| name == kind)
            .expect("chart CRD");
        &version_schema(crd, "v1alpha1").expect("served version")["properties"]["spec"]
    };
    let agent_schema = spec_schema("Agent");
    check_spec::<AgentSpec>(
        &serde_json::json!({"project":"personal","requirements":["mediated_egress"]}),
        agent_schema,
    )
    .expect("placement requirements survive pruning");
    for trust in ["private", "external"] {
        let spec = serde_json::json!({"project": "personal", "trust": trust});
        check_spec::<AgentSpec>(&spec, agent_schema).expect("trust survives pruning");
    }
    let default_agent: AgentSpec = serde_json::from_value(serde_json::json!({
        "project": "personal"
    }))
    .expect("legacy agent spec");
    assert_eq!(
        serde_json::to_value(default_agent).expect("agent serializes")["trust"],
        "private"
    );
    let host_schema = &spec_schema("Org")["properties"]["externalAgents"];
    let mut policy = serde_json::json!({"allowedHosts": ["tools.example.org"]});
    let expected = policy.clone();
    let mut pruner = Pruner {
        dropped: Vec::new(),
        errors: Vec::new(),
    };
    pruner.prune(&mut policy, host_schema, "spec.externalAgents");
    assert!(pruner.dropped.is_empty(), "{:?}", pruner.dropped);
    assert!(pruner.errors.is_empty(), "{:?}", pruner.errors);
    assert_eq!(policy, expected);
}

fn duration(text: &str) -> Duration {
    Duration::parse(text).expect("valid duration")
}

/// A step with every shared field set around `kind`.
fn step(id: String, kind: StepKind, compensate: bool) -> WorkflowStep {
    WorkflowStep {
        timeout: Some(duration("5m")),
        retry: Some(StepRetry {
            max_attempts: 3,
            backoff: StepBackoff {
                initial: duration("10s"),
                max: duration("1m"),
            },
        }),
        on_failure: compensate.then(|| {
            Box::new(step(
                format!("{id}-undo"),
                StepKind::Workflow(WorkflowCallStep {
                    wait: Some(false),
                    on_parent_close: Some(daimyo_types::crd::ClosePolicy::Cancel),
                    signal: None,
                    cancel: None,
                    workflow: "undo".to_owned(),
                    input: Some("input".to_owned()),
                }),
                false,
            ))
        }),
        id,
        kind,
    }
}

/// The step kind's name, matched exhaustively so a new kind must be added to
/// [`every_kind`].
fn kind_name(kind: &StepKind) -> &'static str {
    match kind {
        StepKind::Agent(_) => "agent",
        StepKind::Approval(_) => "approval",
        StepKind::WaitEvent(_) => "waitEvent",
        StepKind::Timer(_) => "timer",
        StepKind::AcquireLease(_) => "acquireLease",
        StepKind::Parallel(_) => "parallel",
        StepKind::Map(_) => "map",
        StepKind::Board(_) => "board",
        StepKind::Await(_) => "await",
        StepKind::Machine(_) => "machine",
        StepKind::Loop(_) => "loop",
        StepKind::Workflow(_) => "workflow",
        StepKind::Call(_) => "call",
        StepKind::Swarm(_) => "swarm",
        StepKind::Condition { .. } => "condition",
    }
}

/// One step of every kind with every field set; composite steps nest
/// `every_kind` one level shallower (leaf kinds only at depth 0).
fn every_kind(prefix: &str, depth: usize) -> Vec<WorkflowStep> {
    let mut kinds = vec![
 serde_json::from_value(serde_json::json!({"board":{"swarm":"input.id","request":{"assignee":"a","title":"t","input":"input","resultSchema":{},"onRunClose":"cancel","maxAttempts":1}}})).unwrap(),
 serde_json::from_value(serde_json::json!({"await":{"any":[{"board":{"swarm":"input.id","items":"input.items","mode":"any"}},{"approval":"input.id"},{"approval":{"id":"input.id"}},{"approval":{"ids":"run.openHandles.approvals","mode":"all"}}]}})).unwrap(),
        StepKind::Agent(AgentStep {
            memory: Vec::new(),
            agent: "siege".to_owned(),
            operation: "attack".to_owned(),
            input: "input".to_owned(),
            endpoint: Some("\"canary\"".to_owned()),
            model: Some("\"moira/frontier\"".to_owned()),
            reasoning_effort: Some("\"high\"".to_owned()),
            priority: None,
            fairness_key: None,
            session: Some(daimyo_types::crd::SessionTargetSpec {
                key: "'incident:' + input.id".to_owned(),
                on_missing: Some(daimyo_types::session::SessionMissingPolicy::Create),
                on_closed: Some(daimyo_types::session::SessionClosedPolicy::Recreate),
                idle_ttl: Some(duration("15m")),
                max_lifetime: Some(duration("7d")),
            }),
        }),
        StepKind::Agent(AgentStep {
            memory: Vec::new(),
            agent: "triage".to_owned(),
            operation: "decide".to_owned(),
            input: "input".to_owned(),
            endpoint: None,
            model: None,
            reasoning_effort: None,
            priority: Some(1),
            fairness_key: Some("\"triage-\" + input.id".to_owned()),
            session: None,
        }),
        StepKind::Approval(ApprovalStep {wait:Some(false),
            title: "\"title\"".to_owned(),
            description: Some("\"description\"".to_owned()),
            assignees: vec!["group:devs".to_owned()],
            form: FreeformJson(serde_json::json!({
                "type": "object",
                "properties": {"notes": {"type": "string"}},
            })),
            decisions: vec!["accept".to_owned(), "reject".to_owned()],
        }),
        StepKind::WaitEvent(WaitEventStep {
            subject: Some("daimyo.org.ext.ci".to_owned()),
            source: None,
            filter: Some("true".to_owned()),
        }),
        StepKind::AcquireLease(daimyo_types::crd::WorkflowLeaseStep{resource:"repo/main".into(), release_on:Some(daimyo_types::crd::WorkflowLeaseRelease::Chain)}),
        StepKind::Timer(TimerStep {
            duration: Some(duration("1h")),
            until: Some("now".to_owned()),
        }),
        StepKind::Workflow(WorkflowCallStep {wait:Some(false),on_parent_close:Some(daimyo_types::crd::ClosePolicy::Cancel),signal:None,cancel:None,
            workflow: "child".to_owned(),
            input: Some("input".to_owned()),
        }),
        StepKind::Call(CallStep {
            grant: "api".to_owned(),
            method: Some("POST".to_owned()),
            path: Some("\"/v1/items\"".to_owned()),
            headers: [("X-Request".to_owned(), "\"abc\"".to_owned())]
                .into_iter()
                .collect(),
            body: Some("{\"ok\": true}".to_owned()),
            tool: None,
            arguments: None,
            timeout: Some(duration("30s")),
        }),
        StepKind::Swarm(SwarmStep {
            wait: Some(true), bootstrap: None, on_parent_close: None,
            key: Some("'incident:' + input.id".to_owned()),
            on_missing: Some(daimyo_types::session::SessionMissingPolicy::Create),
            on_closed: Some(daimyo_types::session::SessionClosedPolicy::Recreate),
            on_busy: Some(daimyo_types::session::SwarmBusyPolicy::Queue),
            ttl: Some(duration("2h")),
            budget_usd: Some(5.0),
            member_turn_budget_usd: Some(1.0),
            max_hops: Some(8),
            max_members: Some(16),
            max_concurrent_sessions: Some(4),
            approvers: vec!["group:sec".to_owned()],
            members: vec![SwarmStepMember {
                agent: "siege".to_owned(),
                operation: "chat".to_owned(),
                alias: Some("lead".to_owned()),
                endpoint: Some("\"stable\"".to_owned()),
                idle_ttl: Some(duration("10m")),
                turn_budget_usd: Some(0.5),
                warm: true,
                reply_to: Some("owner".to_owned()),
                memory: Vec::new(),
            }],
            to: vec!["lead".to_owned()],
            prompt: "\"Investigate \" + input.id".to_owned(),
            close_on_complete: Some(false),
            output_schema: Some(FreeformJson(serde_json::json!({
                "type": "object",
                "required": ["ok"],
                "properties": {"ok": {"type": "boolean"}}
            }))),
        }),
    ];
    if let Some(below) = depth.checked_sub(1) {
        let nested = |name: &str| every_kind(&format!("{prefix}{name}-"), below);
        kinds.extend([
            StepKind::Parallel(ParallelStep {
                branches: vec![nested("branch0"), nested("branch1")],
            }),
            StepKind::Map(MapStep {
                items: "input.items".to_owned(),
                max_concurrency: 4,
                steps: nested("map"),
            }),
StepKind::Machine(serde_json::from_value(serde_json::json!({"initial":"a","maxTransitions":1,"input":"input","onLimit":"b","states":{"a":{"enter":nested("machine"),"onFailure":[{"to":"b","when":"true","with":"error.path"}],"transitions":[{"to":"b","when":"true","with":"state.input"}]},"b":{"return":"state.input"}}})).unwrap()),
            StepKind::Loop(LoopStep {
                r#while: "true".to_owned(),
                max_iterations: 5,
                steps: nested("loop"),
            }),
            StepKind::Condition {
                condition: "true".to_owned(),
                then: nested("then"),
                r#else: nested("else"),
            },
        ]);
    }
    kinds
        .into_iter()
        .map(|kind| {
            let suffix = match &kind {
                StepKind::Agent(a) if a.priority.is_some() => "-ranked",
                _ => "",
            };
            step(format!("{prefix}{}{suffix}", kind_name(&kind)), kind, true)
        })
        .collect()
}

#[test]
fn every_step_kind_survives_structural_pruning_at_every_depth() {
    let mut spec: WorkflowSpec = serde_json::from_value(serde_json::json!({
        "project": "siege",
        "input": {"schema": {"type": "object"}},
        "triggers": [{
            "subject": "daimyo.org.ext.ci",
            "filter": "true",
            "input": "event.data",
            "key": "event.data.id",
            "onOverlap": "skip",
            "cooldown": "5m",
            "batchWindow": "30s",
            "batchMaxEvents": 20
        }],
        "grants": [{
            "name": "api",
            "http": {
                "baseUrl": "https://api.example.org",
                "pathPrefixes": ["/v1/"]
            }
        }],
        "timeout": "6h",
        "steps": [],
    }))
    .expect("workflow skeleton parses");
    // Three levels of composites: deeper than the CRD declares in full.
    spec.steps = every_kind("", 3);
    let kinds: std::collections::BTreeSet<&str> = spec
        .steps
        .iter()
        .map(|step| kind_name(&step.kind))
        .collect();
    assert_eq!(kinds.len(), 15, "every step kind is covered: {kinds:?}");
    spec.validate().expect("the covering workflow is valid");

    let crd = serde_json::to_value(Workflow::crd()).expect("CRD serializes");
    let schema = version_schema(&crd, "v1alpha1").expect("v1alpha1 is served");
    let value = serde_json::to_value(&spec).expect("spec serializes");
    check_spec::<WorkflowSpec>(&value, &schema["properties"]["spec"])
        .unwrap_or_else(|problem| panic!("{problem}"));
}

#[test]
fn pinned_endpoints_survive_structural_pruning() {
    let crds = chart_crds();
    let (_, crd) = crds
        .iter()
        .find(|(kind, _)| kind == "Agent")
        .expect("the chart has the Agent CRD");
    let schema = version_schema(crd, "v1alpha1").expect("v1alpha1 is served");
    let (_, mut agent) = documents(&repo_root().join("deploy/examples"))
        .into_iter()
        .find(|(_, document)| document["kind"] == "Agent")
        .expect("an example Agent");
    agent["spec"]["endpoints"] = serde_json::json!({
        "stable": {"revision": {"pinned": "r-1"}},
        "direct": {"revision": "r-2"},
        "canary": {"revision": "latest", "weight": 10},
    });
    let spec: AgentSpec =
        serde_json::from_value(agent["spec"].clone()).expect("the pinned agent parses");
    assert!(matches!(
        spec.endpoints["stable"].revision,
        RevisionRef::Pinned(_)
    ));
    assert!(matches!(
        &spec.endpoints["direct"].revision,
        RevisionRef::Pinned(id) if id.as_str() == "r-2"
    ));
    check_spec::<AgentSpec>(&agent["spec"], &schema["properties"]["spec"])
        .unwrap_or_else(|problem| panic!("{problem}"));
}

/// A real standalone Schedule, including nested JSON the apiserver must keep.
fn standalone_schedule_document() -> Value {
    serde_json::json!({
        "apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "Schedule",
        "metadata": {"name": "hourly", "namespace": "org-personal"},
        "spec": {"project": "personal", "target": {"agent": "echo", "operation": "say"},
                 "cron": "0 * * * *", "input": {"message": "hello", "nested": {"a": [1, true]}}}
    })
}

#[test]
fn standalone_schedule_round_trips_object_input_and_rejects_scalars() {
    let document = standalone_schedule_document();
    let schedule: Schedule = serde_json::from_value(document.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(&schedule).unwrap()["spec"]["input"],
        document["spec"]["input"]
    );
    for bad in [
        serde_json::json!([]),
        serde_json::json!("CEL is not accepted"),
        serde_json::json!(1),
    ] {
        let mut invalid = document.clone();
        invalid["spec"]["input"] = bad;
        assert!(serde_json::from_value::<Schedule>(invalid).is_err());
    }
    let mut omitted = document.clone();
    omitted["spec"]["input"] = serde_json::Value::Null;
    let parsed: Schedule = serde_json::from_value(omitted).unwrap();
    assert!(parsed.spec.input.is_none());
}

#[test]
fn standalone_schedule_input_schema_preserves_nested_json() {
    let crd = serde_json::to_value(Schedule::crd()).expect("CRD serializes");
    let schema = version_schema(&crd, "v1alpha1").expect("v1alpha1 is served");
    let input = &schema["properties"]["spec"]["properties"]["input"];
    assert_eq!(input["type"], "object");
    assert_eq!(input["x-kubernetes-preserve-unknown-fields"], true);
    let document = standalone_schedule_document();
    check_spec::<ScheduleResourceSpec>(&document["spec"], &schema["properties"]["spec"])
        .unwrap_or_else(|problem| panic!("{problem}"));
    let mut pruned = document["spec"].clone();
    let mut pruner = Pruner {
        dropped: Vec::new(),
        errors: Vec::new(),
    };
    pruner.prune(&mut pruned, &schema["properties"]["spec"], "spec");
    assert!(pruner.errors.is_empty(), "{:?}", pruner.errors);
    assert_eq!(pruned["input"]["nested"]["a"], serde_json::json!([1, true]));
}

#[test]
fn sandbox_class_env_survives_structural_pruning() {
    let crd = serde_json::to_value(SandboxClass::crd()).expect("CRD serializes");
    let schema = version_schema(&crd, "v1alpha1").expect("v1alpha1 is served");
    let spec = serde_json::json!({
        "image": "registry.example/daimyo/shell@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "resources": {"cpu": "500m", "memory": "1Gi", "workspace": "2Gi"},
        "defaultTtl": "1h",
        "maxTtl": "24h",
        "egress":[{"destination":"registry.example.org","port":443,"protocol":"TCP"},
                  {"destination":"mirror.build.svc","port":8081},
                  {"destination":"10.24.0.0/16","port":123,"protocol":"UDP"}],
        "env": {
            "HTTP_PROXY": "http://egress.internal:3128",
            "HTTPS_PROXY": "http://egress.internal:3128",
            "NO_PROXY": "localhost,127.0.0.1"
        }
    });
    check_spec::<SandboxClassSpec>(&spec, &schema["properties"]["spec"])
        .unwrap_or_else(|problem| panic!("{problem}"));
}

/// The chart files are exactly what the generator prints, byte for byte:
/// comparing parsed YAML (above) cannot see YAML 1.1 hazards such as an
/// unquoted `on:` key, which a regeneration once silently reintroduced
/// over the hand fix in e33318c5.
#[test]
fn chart_crd_files_are_the_generated_text_with_yaml11_safe_keys() {
    for crd in daimyo_types::crd_yaml::all() {
        let plural = crd.spec.names.plural.clone();
        let generated = daimyo_types::crd_yaml::quote_yaml11_keys(
            &serde_yaml::to_string(&crd).expect("CRD serializes"),
        );
        let path = repo_root().join(format!("deploy/helm/daimyo/crds/daimyo-{plural}.yaml"));
        let committed = std::fs::read_to_string(&path).expect("chart CRD readable");
        assert!(
            committed == generated,
            "{} differs from the generator; regenerate it with \
             `cargo run -q -p daimyo-types --example crds`",
            path.display()
        );
        assert!(
            !committed.lines().any(|l| l.trim_start() == "on:"),
            "{} has an unquoted `on:` key",
            path.display()
        );
    }
}

#[test]
fn machine_language_survives_agent_pruning() {
    let crds = chart_crds();
    let (_, crd) = crds.iter().find(|(name, _)| name == "Agent").unwrap();
    let spec = &version_schema(crd, "v1alpha1").unwrap()["properties"]["spec"];
    let machine = &spec["properties"]["sessions"]["properties"]["machine"];
    let value = serde_json::json!({"initial":"start","derived":{"op":"input.op"},
        "actionGroups":{"work":{"params":["name"],"actions":[{"runTurn":{"item":"data.request","select":{"allowed":["say"],"expr":"local.name"},
        "retry":{"attempts":2,"on":["start"],"backoff":{"initial":"1s","max":"5s"}}}}]}},
        "states":{"start":{"on":[{"event":{"kind":"message"},"let":[{"name":"op","value":"derived('op')"}],
        "actions":[{"use":{"group":"work","args":{"name":"local.op"}}},
                   {"withdrawApproval":{"key":"deploy", "name":"receipt", "correlation":"input.id"}}]}]}}});
    check_spec::<daimyo_types::machine::MachineDef>(&value, machine).unwrap();
    for generation in [serde_json::json!(2), serde_json::json!("input.revision")] {
        let value = serde_json::json!({"version":2,"initial":"write","maxLifetime":"1h","onError":"done",
          "inputSchema":{"type":"object","properties":{"revision":{"type":"integer"}}},
          "workflowMemberOutputs":{"builder":{"work":{"type":"string"}}},
          "states":{"write":{"timeout":{"after":"10m","to":"done","awaitsItem":"data.request"},"enter":[{"call":{
           "grant":"api","method":"PUT","mutation":{"kind":"deduplicated","generation":generation,
           "resource":"'doc'","operation":"update","inputs":"input"}}}]},"done":{"terminal":true}}});
        check_spec::<daimyo_types::machine::MachineDef>(&value, machine).unwrap();
    }
}

#[test]
fn compiled_generation_survives_agent_status_pruning() {
    let crds = chart_crds();
    let (_, crd) = crds
        .iter()
        .find(|(kind, _)| kind == "Agent")
        .expect("chart CRD");
    let status = &version_schema(crd, "v1alpha1").expect("served version")["properties"]["status"];
    let condition = serde_json::json!({"type": "Compiled", "status": "True", "reason": "Valid",
        "message": "revision compiled", "lastTransitionTime": "2026-01-01T00:00:00Z",
        "observedGeneration": 52});
    check_spec::<daimyo_types::crd::Status>(
        &serde_json::json!({"conditions": [condition]}),
        status,
    )
    .expect("observedGeneration is kept");

    // A condition written before the field existed still parses.
    let mut old = condition;
    old.as_object_mut().unwrap().remove("observedGeneration");
    let old: daimyo_types::crd::Condition = serde_json::from_value(old).unwrap();
    assert_eq!(old.observed_generation, None);
}
