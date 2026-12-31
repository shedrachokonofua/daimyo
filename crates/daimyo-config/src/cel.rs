//! CEL validation for `Agent` triggers, `Workflow` graphs and `Policy` text (§11, W1).
//!
//! Every CEL expression in an `Agent` or `Workflow` spec is compiled here at
//! controller time; a compile error becomes a `Ready=False` condition with
//! reason [`CEL_INVALID_REASON`]. [`validate_policy`] parses Cedar text with
//! the shared authorizer so an invalid policy is reported the same way.

use daimyo_expr::{CEL_INVALID_REASON, Expr};
use daimyo_types::crd::{AgentSpec, Condition, PolicySpec, WorkflowSpec};

pub use daimyo_expr::CEL_INVALID_REASON as CEL_INVALID;

/// Compiles every CEL expression in an `Agent` spec: each trigger's `filter`
/// and `input` (§6.1), each schedule's `input` (§12.6), each harness
/// operation's `promptTemplate` (§6.3), and each tool permission policy's
/// `when` rule (§9.4). A policy entry that is malformed — an `auto` policy
/// with no `when`, or an empty tool name — is reported as `ToolPolicyInvalid`
/// rather than `CelInvalid`.
///
/// Returns the `Ready=False` conditions, one per expression that does not
/// compile; an empty vector means every expression compiled.
pub fn validate_agent_cel(agent: &AgentSpec) -> Vec<Condition> {
    let mut conditions = Vec::new();
    for (index, trigger) in agent.triggers.iter().enumerate() {
        match trigger.resolved_source() {
            Ok(source) => {
                for issue in daimyo_types::trigger_source::validate_source_syntax(&source) {
                    conditions.push(cel_invalid(format!("triggers[{index}]: {issue}")));
                }
                let mut src_cels = Vec::new();
                source.cel_expressions(&format!("triggers[{index}].source"), &mut src_cels);
                for (path, expr) in src_cels {
                    if let Err(err) = Expr::compile(&expr) {
                        conditions
                            .push(cel_invalid(format!("{path} expression is invalid: {err}")));
                    }
                }
            }
            Err(err) => conditions.push(cel_invalid(format!("triggers[{index}]: {err}"))),
        }
        if let Some(hb) = &trigger.heartbeat {
            if trigger
                .resolved_source()
                .is_ok_and(|s| s.nats_subject().is_some())
            {
                conditions.push(cel_invalid(format!(
                    "triggers[{index}].heartbeat is not supported on NATS agent triggers"
                )));
            }
            for issue in daimyo_types::trigger_source::validate_heartbeat_policy(hb) {
                conditions.push(cel_invalid(format!("triggers[{index}].heartbeat: {issue}")));
            }
            if let Some(hours) = &hb.active_hours
                && let Err(err) = daimyo_cron::validate_timezone(&hours.timezone)
            {
                conditions.push(cel_invalid(format!(
                    "triggers[{index}].heartbeat.activeHours.timezone: {err}"
                )));
            }
            let mut hb_cels = Vec::new();
            hb.cel_expressions(&format!("triggers[{index}].heartbeat"), &mut hb_cels);
            for (path, expr) in hb_cels {
                if let Err(err) = Expr::compile(&expr) {
                    conditions.push(cel_invalid(format!("{path} expression is invalid: {err}")));
                }
            }
        }
        if let Some(filter) = &trigger.filter
            && let Err(err) = Expr::compile(filter)
        {
            conditions.push(cel_invalid(format!(
                "triggers[{index}].filter expression is invalid: {err}"
            )));
        }
        if let Some(input) = &trigger.input
            && let Err(err) = Expr::compile(input)
        {
            conditions.push(cel_invalid(format!(
                "triggers[{index}].input expression is invalid: {err}"
            )));
        }
        if trigger.session.is_some() && trigger.swarm.is_some() {
            conditions.push(cel_invalid(format!(
                "triggers[{index}] cannot set both `session` and `swarm`"
            )));
        }
        if let Some(session) = &trigger.session
            && let Err(err) = Expr::compile(&session.key)
        {
            conditions.push(cel_invalid(format!(
                "triggers[{index}].session.key expression is invalid: {err}"
            )));
        }
        if let Some(swarm) = &trigger.swarm {
            if swarm.id.is_some() == swarm.key.is_some() {
                conditions.push(cel_invalid(format!(
                    "triggers[{index}].swarm must set exactly one of `id` or `key`"
                )));
            }
            if let Some(id_expr) = &swarm.id
                && let Err(err) = Expr::compile(id_expr)
            {
                conditions.push(cel_invalid(format!(
                    "triggers[{index}].swarm.id expression is invalid: {err}"
                )));
            }
            if let Some(key_expr) = &swarm.key
                && let Err(err) = Expr::compile(key_expr)
            {
                conditions.push(cel_invalid(format!(
                    "triggers[{index}].swarm.key expression is invalid: {err}"
                )));
            }
        }
    }
    for (index, schedule) in agent.schedules.iter().enumerate() {
        if schedule.session.is_some() && schedule.swarm.is_some() {
            conditions.push(cel_invalid(format!(
                "schedules[{index}] cannot set both `session` and `swarm`"
            )));
        }
        if let Some(session) = &schedule.session
            && let Err(err) = Expr::compile(&session.key)
        {
            conditions.push(cel_invalid(format!(
                "schedules[{index}].session.key expression is invalid: {err}"
            )));
        }
        if let Some(swarm) = &schedule.swarm {
            if swarm.id.is_some() == swarm.key.is_some() {
                conditions.push(cel_invalid(format!(
                    "schedules[{index}].swarm must set exactly one of `id` or `key`"
                )));
            }
            if let Some(id_expr) = &swarm.id
                && let Err(err) = Expr::compile(id_expr)
            {
                conditions.push(cel_invalid(format!(
                    "schedules[{index}].swarm.id expression is invalid: {err}"
                )));
            }
            if let Some(key_expr) = &swarm.key
                && let Err(err) = Expr::compile(key_expr)
            {
                conditions.push(cel_invalid(format!(
                    "schedules[{index}].swarm.key expression is invalid: {err}"
                )));
            }
        }
        if let Some(policy) = &schedule.policy {
            for issue in daimyo_types::trigger_source::validate_heartbeat_policy(policy) {
                conditions.push(cel_invalid(format!("schedules[{index}].policy: {issue}")));
            }
            if let Some(hours) = &policy.active_hours
                && let Err(err) = daimyo_cron::validate_timezone(&hours.timezone)
            {
                conditions.push(cel_invalid(format!(
                    "schedules[{index}].policy.activeHours.timezone: {err}"
                )));
            }
            let mut pol_cels = Vec::new();
            policy.cel_expressions(&format!("schedules[{index}].policy"), &mut pol_cels);
            for (path, expr) in pol_cels {
                if let Err(err) = Expr::compile(&expr) {
                    conditions.push(cel_invalid(format!("{path} expression is invalid: {err}")));
                }
            }
        }
        if let Some(input) = &schedule.input
            && let Err(err) = Expr::compile(input)
        {
            conditions.push(cel_invalid(format!(
                "schedules[{index}].input expression is invalid: {err}"
            )));
        }
    }
    for operation in &agent.operations {
        if let Some(template) = &operation.prompt_template
            && let Err(err) = Expr::compile(template)
        {
            conditions.push(cel_invalid(format!(
                "operations[{}].promptTemplate expression is invalid: {err}",
                operation.name
            )));
        }
    }
    for (index, grant) in agent.grants.iter().enumerate() {
        let Some(tools) = grant.mcp.as_ref().and_then(|mcp| mcp.tools.as_ref()) else {
            continue;
        };
        for (tool_index, tool) in tools.iter().enumerate() {
            let entry = tool.entry();
            let path = format!("grants[{index}].mcp.tools[{tool_index}]");
            conditions.extend(validate_tool_entry(
                &path,
                &entry.name,
                entry.policy,
                entry.when.as_deref(),
            ));
        }
    }
    if let Some(harness) = &agent.harness {
        for group in daimyo_types::tool_policy::BUILTIN_GROUPS {
            let Some(policy) = harness.tools.group(group).and_then(|tool| tool.policy()) else {
                continue;
            };
            conditions.extend(validate_tool_entry(
                &format!("harness.tools.{group}"),
                group,
                policy.policy,
                policy.when.as_deref(),
            ));
        }
    }
    conditions
}

/// Validates org-wide tool policies at reconcile time (§9.4).
pub fn validate_org_tool_policies(org: &daimyo_types::crd::OrgSpec) -> Vec<Condition> {
    org.tool_policies
        .iter()
        .enumerate()
        .flat_map(|(index, entry)| {
            validate_tool_entry(
                &format!("toolPolicies[{index}]"),
                &entry.name,
                entry.policy,
                entry.when.as_deref(),
            )
            .into_iter()
            .map(|condition| tool_policy_invalid(condition.message))
        })
        .collect()
}

/// Validates one tool policy entry (§9.4): its name is non-empty, an `auto`
/// policy carries a `when` rule, and every `when` rule compiles.
fn validate_tool_entry(
    path: &str,
    name: &str,
    policy: daimyo_types::tool_policy::ToolPolicy,
    when: Option<&str>,
) -> Vec<Condition> {
    use daimyo_types::tool_policy::ToolPolicy;
    let mut conditions = Vec::new();
    if name.is_empty() {
        conditions.push(tool_policy_invalid(format!(
            "{path}: the tool name is empty"
        )));
    }
    match (policy, when) {
        (ToolPolicy::Auto, None) => conditions.push(tool_policy_invalid(format!(
            "{path}: an `auto` policy needs a `when` CEL rule"
        ))),
        (_, Some(when)) => {
            if let Err(err) = Expr::compile(when) {
                conditions.push(cel_invalid(format!(
                    "{path}.when expression is invalid: {err}"
                )));
            }
        }
        _ => {}
    }
    conditions
}

/// A `Ready=False` condition with reason `ToolPolicyInvalid`.
fn tool_policy_invalid(message: String) -> Condition {
    Condition::new(
        "Ready",
        "False",
        crate::compile::reason::TOOL_POLICY_INVALID,
        message,
    )
}

/// Compiles every CEL expression in a `Workflow` spec and validates its
/// shape: triggers, every step's expressions recursively, and sibling step
/// ids (§11).
///
/// Returns the `Ready=False` conditions; an empty vector means the spec is
/// ready. Shape errors use reason `WorkflowInvalid`.
pub fn validate_workflow(spec: &WorkflowSpec) -> Vec<Condition> {
    let mut conditions = Vec::new();
    if let Err(err) = spec.validate() {
        conditions.push(Condition::new(
            "Ready",
            "False",
            "WorkflowInvalid",
            format!("workflow shape is invalid: {err}"),
        ));
    }
    if let Err(err) = input_schema_compiles(&spec.input.schema) {
        conditions.push(Condition::new(
            "Ready",
            "False",
            "SchemaInvalid",
            format!("workflow input schema is invalid: {err}"),
        ));
    }
    for (name, schema) in &spec.signals {
        if let Err(err) = input_schema_compiles(schema.0.get("schema").unwrap_or(&schema.0)) {
            conditions.push(Condition::new(
                "Ready",
                "False",
                "SchemaInvalid",
                format!("signals.{name} is invalid: {err}"),
            ));
        }
    }
    for (role, schema) in spec.swarm_output_schemas() {
        if let Err(err) = input_schema_compiles(schema) {
            conditions.push(Condition::new(
                "Ready",
                "False",
                "SchemaInvalid",
                format!("{role} is invalid: {err}"),
            ));
        }
    }
    for issue in daimyo_machine::validate::workflow_bindings(&spec.steps) {
        conditions.push(cel_invalid(format!("{}: {}", issue.path, issue.message)));
    }
    for (role, expr) in spec.cel_expressions() {
        if let Err(err) = Expr::compile(expr) {
            conditions.push(cel_invalid(format!("{role} expression is invalid: {err}")));
        }
    }
    conditions
}

/// A `Ready=False` condition with reason [`CEL_INVALID_REASON`].
pub fn cel_invalid(message: String) -> Condition {
    Condition::new("Ready", "False", CEL_INVALID_REASON, message)
}

/// Parses `Policy` Cedar text with the shared authorizer.
///
/// Returns `None` when the text loads; otherwise the `Ready=False`
/// condition (`PolicyInvalid`) explaining why.
pub fn validate_policy(spec: &PolicySpec) -> Option<Condition> {
    let id = "policy".to_owned();
    match daimyo_authz::Authorizer::new(&[(id, spec.text.clone())]) {
        Ok(_) => None,
        Err(err) => Some(Condition::new(
            "Ready",
            "False",
            "PolicyInvalid",
            format!("policy text is invalid: {err}"),
        )),
    }
}

/// Checks that the workflow input schema compiles as a JSON Schema.
fn input_schema_compiles(schema: &serde_json::Value) -> Result<(), String> {
    jsonschema::validator_for(schema)
        .map(|_| ())
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn valid_agent_triggers_compile_clean() {
        let agent: AgentSpec = serde_json::from_value(json!({
            "project": "marrow",
            "contract": "v1",
            "image": "registry.example/marrow@sha256:abcd",
            "resources": {"cpu": "1", "memory": "2Gi", "workspace": "4Gi"},
            "operations": [],
            "config": {"bundle": "marrow", "version": 1},
            "triggers": [{
                "subject": "daimyo.seven30.ext.gitlab",
                "filter": "event.data.object_kind == \"push\"",
                "operation": "revise",
                "input": "{\"commit\": event.data.after}"
            }]
        }))
        .unwrap();
        assert!(validate_agent_cel(&agent).is_empty());
    }

    #[test]
    fn invalid_agent_trigger_is_cel_invalid() {
        let agent: AgentSpec = serde_json::from_value(json!({
            "project": "marrow",
            "contract": "v1",
            "image": "registry.example/marrow@sha256:abcd",
            "resources": {"cpu": "1", "memory": "2Gi", "workspace": "4Gi"},
            "operations": [],
            "config": {"bundle": "marrow", "version": 1},
            "triggers": [{
                "subject": "daimyo.seven30.ext.gitlab",
                "filter": "event.data.",
                "operation": "revise"
            }]
        }))
        .unwrap();
        let conditions = validate_agent_cel(&agent);
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].r#type, "Ready");
        assert_eq!(conditions[0].status, "False");
        assert_eq!(conditions[0].reason, CEL_INVALID_REASON);
        assert!(
            conditions[0].message.contains("triggers[0].filter"),
            "{}",
            conditions[0].message
        );
    }

    #[test]
    fn agent_trigger_session_and_swarm_cel_validation() {
        // Valid keyed session trigger.
        let valid_session: AgentSpec = serde_json::from_value(json!({
            "project": "inquest",
            "harness": {"kind": "molecule", "model": "opus"},
            "operations": [{"name": "triage"}],
            "triggers": [{
                "subject": "daimyo.seven30.ext.grafana",
                "operation": "triage",
                "session": {
                    "key": "'incident:' + event.data.groupKey",
                    "onMissing": "create",
                    "onClosed": "recreate"
                }
            }]
        }))
        .unwrap();
        assert!(validate_agent_cel(&valid_session).is_empty());

        // Valid keyed swarm trigger.
        let valid_swarm: AgentSpec = serde_json::from_value(json!({
            "project": "inquest",
            "harness": {"kind": "molecule", "model": "opus"},
            "operations": [{"name": "triage"}],
            "triggers": [{
                "subject": "daimyo.seven30.swarms.>",
                "filter": "event.data.authorKind == 'user'",
                "operation": "triage",
                "swarm": {
                    "key": "'eng:' + event.data.swarm",
                    "to": ["coordinator"]
                }
            }]
        }))
        .unwrap();
        assert!(validate_agent_cel(&valid_swarm).is_empty());

        // Invalid: both session and swarm set, plus bad CEL in session.key and neither swarm.id nor swarm.key.
        let invalid: AgentSpec = serde_json::from_value(json!({
            "project": "inquest",
            "harness": {"kind": "molecule", "model": "opus"},
            "operations": [{"name": "triage"}],
            "triggers": [{
                "subject": "daimyo.seven30.ext.grafana",
                "operation": "triage",
                "session": { "key": "event.data." },
                "swarm": { "to": ["lead"] }
            }]
        }))
        .unwrap();
        let conds = validate_agent_cel(&invalid);
        assert!(
            conds
                .iter()
                .any(|c| c.message.contains("triggers[0].session.key")),
            "{conds:?}"
        );
        assert!(
            conds
                .iter()
                .any(|c| c.message.contains("cannot set both `session` and `swarm`")),
            "{conds:?}"
        );
        assert!(
            conds
                .iter()
                .any(|c| c.message.contains("must set exactly one of `id` or `key`")),
            "{conds:?}"
        );
    }

    #[test]
    fn invalid_agent_schedule_input_is_cel_invalid() {
        let agent: AgentSpec = serde_json::from_value(json!({
            "project": "marrow",
            "contract": "v1",
            "image": "registry.example/marrow@sha256:abcd",
            "resources": {"cpu": "1", "memory": "2Gi", "workspace": "4Gi"},
            "operations": [],
            "config": {"bundle": "marrow", "version": 1},
            "schedules": [{
                "name": "hourly",
                "cron": "0 * * * *",
                "operation": "say",
                "input": "{\"at\": scheduledAt"
            }]
        }))
        .unwrap();
        let conditions = validate_agent_cel(&agent);
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].reason, CEL_INVALID_REASON);
        assert!(
            conditions[0].message.contains("schedules[0].input"),
            "{}",
            conditions[0].message
        );
    }

    #[test]
    fn invalid_prompt_template_is_cel_invalid() {
        let agent: AgentSpec = serde_json::from_value(json!({
            "project": "personal",
            "harness": {"kind": "claude-code", "model": "opus"},
            "operations": [
                {"name": "ask"},
                {"name": "triage", "promptTemplate": "'Triage ' + input."}
            ]
        }))
        .unwrap();
        let conditions = validate_agent_cel(&agent);
        assert_eq!(conditions.len(), 1, "{conditions:?}");
        assert_eq!(conditions[0].reason, CEL_INVALID_REASON);
        assert!(
            conditions[0]
                .message
                .contains("operations[triage].promptTemplate"),
            "{}",
            conditions[0].message
        );
    }

    /// `input.(( +` panicked the CEL parser inside the controller's watch
    /// task and crash-looped the server; it must be an ordinary not-ready
    /// condition, as must the other inputs that panicked the old parser.
    #[test]
    fn parser_panic_inputs_are_cel_invalid_not_a_crash() {
        let agent: AgentSpec = serde_json::from_value(json!({
            "project": "personal",
            "harness": {"kind": "claude-code", "model": "opus"},
            "operations": [{"name": "triage", "promptTemplate": "input.(( +"}],
            "triggers": [{
                "subject": "daimyo.seven30.ext.gitlab",
                "filter": "(",
                "input": "!",
                "operation": "triage"
            }]
        }))
        .unwrap();
        let conditions = validate_agent_cel(&agent);
        assert_eq!(conditions.len(), 3, "{conditions:?}");
        for condition in &conditions {
            assert_eq!(condition.r#type, "Ready");
            assert_eq!(condition.status, "False");
            assert_eq!(condition.reason, CEL_INVALID_REASON);
        }
        assert!(
            conditions[2]
                .message
                .contains("operations[triage].promptTemplate"),
            "{}",
            conditions[2].message
        );
    }

    #[test]
    fn section_11_2_workflow_compiles_clean() {
        let workflow: daimyo_types::crd::Workflow = serde_yaml::from_str(
            r#"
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
"#,
        )
        .unwrap();
        assert!(
            validate_workflow(&workflow.spec).is_empty(),
            "{:?}",
            validate_workflow(&workflow.spec)
        );
    }

    #[test]
    fn workflow_lease_compiles_only_prefixed_resources() {
        let lease = |resource: &str| {
            serde_json::from_value::<WorkflowSpec>(json!({
                "project":"siege","input":{"schema":{"type":"object"}},
                "steps":[{"id":"take","acquireLease":{"resource":resource}}]
            }))
            .unwrap()
        };
        let literal = lease("deploy/staging");
        assert!(literal.cel_expressions().is_empty());
        assert!(validate_workflow(&literal).is_empty());
        let dynamic = lease("=input.resource");
        assert_eq!(
            dynamic.cel_expressions(),
            vec![(
                "steps.take.acquireLease.resource".to_owned(),
                "input.resource"
            )]
        );
        assert!(validate_workflow(&dynamic).is_empty());
        assert!(
            validate_workflow(&lease("=input."))
                .iter()
                .any(|c| c.reason == CEL_INVALID_REASON
                    && c.message.contains("steps.take.acquireLease.resource"))
        );
    }

    #[test]
    fn invalid_workflow_cel_is_cel_invalid() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": [{"id": "wait", "waitEvent": {"subject": "s", "filter": "event."}}]
        }))
        .unwrap();
        let conditions = validate_workflow(&spec);
        let invalid = conditions
            .iter()
            .find(|c| c.reason == CEL_INVALID_REASON)
            .expect("a CelInvalid condition");
        assert_eq!(invalid.r#type, "Ready");
        assert_eq!(invalid.status, "False");
        assert!(
            invalid.message.contains("steps.wait.waitEvent.filter"),
            "{}",
            invalid.message
        );
    }

    #[test]
    fn invalid_workflow_schedule_input_is_cel_invalid() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": [{"id": "wait", "waitEvent": {"subject": "s", "filter": "event.data.after"}}],
            "schedules": [{
                "name": "hourly",
                "cron": "0 * * * *",
                "input": "{\"at\": scheduledAt"
            }]
        }))
        .unwrap();
        let conditions = validate_workflow(&spec);
        let invalid = conditions
            .iter()
            .find(|c| c.reason == CEL_INVALID_REASON && c.message.contains("schedules[0].input"))
            .expect("a CelInvalid condition for the schedule input");
        assert_eq!(invalid.status, "False");
    }

    #[test]
    fn workflow_shape_errors_are_reported() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": []
        }))
        .unwrap();
        let conditions = validate_workflow(&spec);
        assert!(
            conditions.iter().any(|c| c.reason == "WorkflowInvalid"),
            "{conditions:?}"
        );
    }

    #[test]
    fn valid_cedar_loads_and_invalid_cedar_is_policy_invalid() {
        let ok = PolicySpec {
            project: None,
            text: "permit(principal, action, resource);".to_owned(),
        };
        assert!(validate_policy(&ok).is_none());
        let bad = PolicySpec {
            project: Some("siege".to_owned()),
            text: "permit (".to_owned(),
        };
        let condition = validate_policy(&bad).expect("invalid cedar");
        assert_eq!(condition.r#type, "Ready");
        assert_eq!(condition.status, "False");
        assert_eq!(condition.reason, "PolicyInvalid");
    }

    #[test]
    fn multi_statement_cedar_with_annotations_validates() {
        let ok = PolicySpec {
            project: None,
            text: r#"
@id("read-all") permit(principal, action == Action::"task::read", resource);
permit(principal, action == Action::"agent::read", resource);
"#
            .to_owned(),
        };
        assert!(validate_policy(&ok).is_none());
        let duplicate = PolicySpec {
            project: None,
            text: r#"
@id("same") permit(principal, action == Action::"task::read", resource);
@id("same") permit(principal, action == Action::"agent::read", resource);
"#
            .to_owned(),
        };
        let condition = validate_policy(&duplicate).expect("duplicate @id");
        assert_eq!(condition.r#type, "Ready");
        assert_eq!(condition.status, "False");
        assert_eq!(condition.reason, "PolicyInvalid");
        assert!(condition.message.contains("same"), "{}", condition.message);
    }
}
