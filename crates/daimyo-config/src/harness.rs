//! Declarative harness agents: the harness config a revision pins (§6.3).
//!
//! A harness agent compiles onto a harness image — the server's built-in
//! image for its kind, or the agent's `harness.image` when it pins one.
//! Everything the harness runner needs — model alias, system prompt,
//! skills, enabled built-in tools, turn limit and the operations with their
//! prompt templates and schemas — is rendered here into one JSON document.
//! The document is the revision's `configContents`, so it is mounted at
//! `DAIMYO_CONFIG` like any bundle and is part of the content hash: changing
//! the system prompt or a skill file creates a new revision.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use daimyo_types::crd::{
    AgentSpec, Condition, HarnessKind, HarnessSpec, ModelRoute, PromptSource, SystemPromptMode,
};

use crate::compile::{CompiledOperation, ConditionReason, SchemaResolver, not_ready};

/// Built-in harness images by kind, each pinned to a digest (§6.3, Y5).
///
/// Comes from the server config (`[harness.images]`); a kind without an
/// entry can be compiled only when the agent pins its own `harness.image`
/// (`HarnessImageMissing` otherwise).
pub type HarnessImages = BTreeMap<HarnessKind, String>;

/// The bundle key holding config files, `path -> text` (§6.3).
///
/// Skill `<name>` is every file under `skills/<name>/`, which must include
/// `skills/<name>/SKILL.md`. Agent definition `<name>` is the file
/// `agents/<name>.md`.
pub const BUNDLE_FILES_KEY: &str = "files";

/// Renders the harness config document for `agent` (§6.3).
///
/// `operations` are the compiled served operations; `bundle` the pinned
/// bundle contents (an empty object without a `config` ref). Returns the
/// conditions that keep it from rendering, one per failure.
pub(crate) async fn render(
    agent: &AgentSpec,
    harness: &HarnessSpec,
    operations: &[CompiledOperation],
    bundle: &Value,
    schemas: &dyn SchemaResolver,
) -> Result<Value, Vec<Condition>> {
    let mut conditions = validate(agent, harness);

    let system_prompt = match &harness.system_prompt {
        None => None,
        Some(PromptSource::Inline(text)) => Some(text.clone()),
        Some(PromptSource::ConfigMap(source)) => {
            match schemas.resolve_text(&source.config_map, &source.key).await {
                Ok(Some(text)) => Some(text),
                Ok(None) => {
                    conditions.push(not_ready(
                        ConditionReason::PromptRefMissing,
                        format!(
                            "system prompt configmap {}/{} was not found",
                            source.config_map, source.key
                        ),
                    ));
                    None
                }
                Err(err) => {
                    conditions.push(not_ready(
                        ConditionReason::PromptRefMissing,
                        format!("system prompt {err}"),
                    ));
                    None
                }
            }
        }
    };

    let mut skills = Map::new();
    for name in &harness.skills {
        match skill_files(bundle, name) {
            Ok(files) => {
                skills.insert(name.clone(), Value::Object(files));
            }
            Err(message) => conditions.push(not_ready(ConditionReason::SkillInvalid, message)),
        }
    }
    for op in &agent.operations {
        if let Some(op_skills) = op.harness.as_ref().and_then(|ov| ov.skills.as_ref()) {
            for name in op_skills {
                if skills.contains_key(name) {
                    continue;
                }
                match skill_files(bundle, name) {
                    Ok(files) => {
                        skills.insert(name.clone(), Value::Object(files));
                    }
                    Err(message) => {
                        conditions.push(not_ready(ConditionReason::SkillInvalid, message))
                    }
                }
            }
        }
    }

    let mut agents = Map::new();
    for name in &harness.agents {
        match agent_definition(agent.config.is_some(), bundle, name) {
            Ok(text) => {
                agents.insert(name.clone(), Value::String(text));
            }
            Err(message) => {
                conditions.push(not_ready(ConditionReason::AgentDefinitionInvalid, message))
            }
        }
    }

    if !conditions.is_empty() {
        return Err(conditions);
    }
    Ok(document(
        agent,
        harness,
        operations,
        system_prompt,
        skills,
        agents,
    ))
}

/// Renders the harness config for a consumer that has the Agent CR alone —
/// the conformance kit (§13.7) — and so neither the pinned ConfigBundle nor
/// the org's ConfigMaps. Bundle skills and `configmap://` system prompts are
/// conditions there, as a `configmap://` schema ref is.
pub fn render_harness_offline(
    agent: &AgentSpec,
    harness: &HarnessSpec,
    operations: &[CompiledOperation],
) -> Result<Value, Vec<Condition>> {
    let mut conditions = validate(agent, harness);

    let system_prompt = match &harness.system_prompt {
        None => None,
        Some(PromptSource::Inline(text)) => Some(text.clone()),
        Some(PromptSource::ConfigMap(source)) => {
            conditions.push(not_ready(
                ConditionReason::PromptRefMissing,
                format!(
                    "system prompt configmap {}/{} cannot be read offline",
                    source.config_map, source.key
                ),
            ));
            None
        }
    };
    for name in &harness.skills {
        conditions.push(not_ready(
            ConditionReason::SkillInvalid,
            format!("skill {name}: the config bundle is not available offline"),
        ));
    }
    for op in &agent.operations {
        if let Some(op_skills) = op.harness.as_ref().and_then(|ov| ov.skills.as_ref()) {
            for name in op_skills {
                conditions.push(not_ready(
                    ConditionReason::SkillInvalid,
                    format!("skill {name}: the config bundle is not available offline"),
                ));
            }
        }
    }

    for name in &harness.agents {
        conditions.push(not_ready(
            ConditionReason::AgentDefinitionInvalid,
            format!("agent {name}: the config bundle is not available offline"),
        ));
    }

    if !conditions.is_empty() {
        return Err(conditions);
    }
    Ok(document(
        agent,
        harness,
        operations,
        system_prompt,
        Map::new(),
        Map::new(),
    ))
}

/// The model and model-slot checks every rendering needs (§6.3).
fn validate(agent: &AgentSpec, harness: &HarnessSpec) -> Vec<Condition> {
    let mut conditions = Vec::new();
    if let Some(sessions) = agent
        .sessions
        .as_ref()
        .filter(|sessions| sessions.background_jobs)
    {
        if !sessions.enabled {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                "background jobs require sessions.enabled: true".to_owned(),
            ));
        }
        if !sessions
            .budget_usd
            .is_some_and(|budget| budget.is_finite() && budget > 0.0)
        {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                "background jobs require a positive finite sessions.budgetUsd".to_owned(),
            ));
        }
    }

    let primary = harness.primary_model();
    if harness.models.primary.is_some() && !harness.model.is_empty() {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            "choose one of harness.model and harness.models.primary".to_owned(),
        ));
    }
    if matches!(harness.models.primary, Some(ModelRoute::Chain { .. }))
        && !harness.fallback_models.is_empty()
    {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            "set primary fallbacks in one place".to_owned(),
        ));
    }
    for (role, route) in harness.models.routes() {
        if !harness.kind.is_molecule()
            && (role == "primary" || matches!(route, ModelRoute::Chain { .. }))
        {
            conditions.push(not_ready(
                ConditionReason::HarnessModelSlotUnsupported,
                format!("models.{role} in this form requires Molecule"),
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for alias in
            std::iter::once(route.model()).chain(route.fallbacks().iter().map(String::as_str))
        {
            if alias.trim().is_empty() || !seen.insert(alias) {
                conditions.push(not_ready(
                    ConditionReason::HarnessUnsupported,
                    format!("empty or duplicate alias in models.{role}"),
                ));
            }
        }
        if role != "primary" {
            for alias in route.fallbacks() {
                if !model_is_granted(agent, alias) {
                    conditions.push(not_ready(
                        ConditionReason::HarnessModelSlotNotGranted,
                        format!("models.{role} fallback {alias:?} is not granted"),
                    ));
                }
            }
        }
    }
    if harness.kind.requires_model_grant() {
        let granted = !primary.trim().is_empty() && model_is_granted(agent, primary);
        if !granted {
            conditions.push(not_ready(
                ConditionReason::HarnessModelNotGranted,
                format!(
                    "harness model {:?} is not in any model grant's models",
                    primary
                ),
            ));
        }
    } else if primary.trim().is_empty() {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!(
                "{} harness requires a non-empty harness.model",
                harness.kind
            ),
        ));
    }

    // A slot the CLI has no dial for is refused here, not silently ignored
    // (§6.3): the runner can only set slots the pinned CLI reads.
    for (slot, alias) in harness.models.filled() {
        if !harness.kind.supports(slot) {
            conditions.push(not_ready(
                ConditionReason::HarnessModelSlotUnsupported,
                format!(
                    "harness model slot {slot} is not supported by the {} harness",
                    harness.kind
                ),
            ));
            continue;
        }
        let granted = agent
            .grants
            .iter()
            .filter_map(|grant| grant.model.as_ref())
            .any(|model| model.models.iter().any(|granted| granted == alias));
        if !granted {
            conditions.push(not_ready(
                ConditionReason::HarnessModelSlotNotGranted,
                format!(
                    "harness model slot {slot} alias {alias:?} is not in any model grant's models"
                ),
            ));
        }
    }

    for alias in harness.primary_fallbacks() {
        if !harness.kind.requires_model_grant() {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                format!(
                    "harness fallback models are not supported by the {} harness; use swarm role failover instead",
                    harness.kind
                ),
            ));
            break;
        }
        let granted = agent
            .grants
            .iter()
            .filter_map(|grant| grant.model.as_ref())
            .any(|model| model.models.iter().any(|granted| granted == alias));
        if !granted {
            conditions.push(not_ready(
                ConditionReason::HarnessModelNotGranted,
                format!("harness fallback model {alias:?} is not in any model grant's models"),
            ));
        }
    }

    // Only omp reads task-agent definitions from its agent directory (§6.3).
    if !harness.agents.is_empty() && harness.kind != HarnessKind::Omp {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!(
                "harness.agents is not supported by the {} harness; only omp reads agent definitions",
                harness.kind
            ),
        ));
    }

    if harness.system_prompt_mode == SystemPromptMode::Replace {
        if !matches!(
            harness.kind,
            HarnessKind::Omp | HarnessKind::Strands | HarnessKind::Molecule
        ) {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                format!(
                    "harness.systemPromptMode: replace is not supported by the {} harness; only omp, strands and molecule support replacing their built-in prompt",
                    harness.kind
                ),
            ));
        }
        if harness.system_prompt.is_none() {
            conditions.push(not_ready(
                ConditionReason::HarnessUnsupported,
                "harness.systemPromptMode: replace requires harness.systemPrompt".to_owned(),
            ));
        }
    }

    if let Some(timezone) = &harness.timezone
        && daimyo_cron::Schedule::parse("0 0 * * *", timezone).is_err()
    {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!("harness.timezone {timezone:?} is not an IANA timezone"),
        ));
    }

    if let Some(temperature) = harness.temperature {
        validate_temperature(
            harness.kind,
            temperature,
            "harness.temperature",
            &mut conditions,
        );
    }

    if let Some(effort) = &harness.reasoning_effort {
        validate_reasoning_effort(
            harness.kind,
            effort,
            "harness.reasoningEffort",
            &mut conditions,
        );
    }
    if harness.plan.is_some() && !harness.kind.is_molecule() {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!(
                "harness.plan is not supported by the {} harness; only molecule supports it",
                harness.kind
            ),
        ));
    }
    for (name, value) in [
        ("childMaxTurns", harness.child_max_turns),
        ("answerRepairAttempts", harness.answer_repair_attempts),
        ("maxIdenticalFailures", harness.max_identical_failures),
    ] {
        if let Some(value) = value {
            validate_molecule_limit(
                harness.kind,
                value,
                &format!("harness.{name}"),
                &mut conditions,
            );
        }
    }

    for op in &agent.operations {
        let Some(ov) = &op.harness else {
            continue;
        };
        if let Some(model) = &ov.model {
            if harness.kind.requires_model_grant() {
                if !model_is_granted(agent, model) {
                    conditions.push(not_ready(
                        ConditionReason::HarnessModelNotGranted,
                        format!(
                            "operation {} harness.model {:?} is not in any model grant's models",
                            op.name, model
                        ),
                    ));
                }
            } else if model.trim().is_empty() {
                conditions.push(not_ready(
                    ConditionReason::HarnessUnsupported,
                    format!(
                        "operation {} harness.model must not be empty for the {} harness",
                        op.name, harness.kind
                    ),
                ));
            }
        }
        if let Some(temperature) = ov.temperature {
            validate_temperature(
                harness.kind,
                temperature,
                &format!("operations[{}].harness.temperature", op.name),
                &mut conditions,
            );
        }
        if let Some(effort) = &ov.reasoning_effort {
            validate_reasoning_effort(
                harness.kind,
                effort,
                &format!("operations[{}].harness.reasoningEffort", op.name),
                &mut conditions,
            );
        }
        for (name, value) in [
            ("childMaxTurns", ov.child_max_turns),
            ("answerRepairAttempts", ov.answer_repair_attempts),
            ("maxIdenticalFailures", ov.max_identical_failures),
        ] {
            if let Some(value) = value {
                validate_molecule_limit(
                    harness.kind,
                    value,
                    &format!("operations[{}].harness.{name}", op.name),
                    &mut conditions,
                );
            }
        }
    }

    if harness.kind.is_molecule() {
        conditions.extend(
            molecule_unsupported(agent, harness)
                .into_iter()
                .map(|message| {
                    not_ready(
                        ConditionReason::HarnessUnsupported,
                        format!("the molecule harness {message}"),
                    )
                }),
        );
    }

    conditions
}

fn model_is_granted(agent: &AgentSpec, alias: &str) -> bool {
    agent
        .grants
        .iter()
        .filter_map(|grant| grant.model.as_ref())
        .any(|model| model.models.iter().any(|granted| granted == alias))
}

fn validate_temperature(
    kind: HarnessKind,
    temperature: f64,
    field: &str,
    conditions: &mut Vec<Condition>,
) {
    if !kind.supports_temperature() {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!(
                "{field} is not supported by the {kind} harness; only molecule supports temperature"
            ),
        ));
    } else if !(temperature.is_finite() && (0.0..=2.0).contains(&temperature)) {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!("{field} must be finite and within 0.0..=2.0, got {temperature}"),
        ));
    }
}

fn validate_reasoning_effort(
    kind: HarnessKind,
    effort: &str,
    field: &str,
    conditions: &mut Vec<Condition>,
) {
    if let Err(message) = kind.validate_reasoning_effort(effort, field) {
        conditions.push(not_ready(ConditionReason::HarnessUnsupported, message));
    }
}

fn validate_molecule_limit(
    kind: HarnessKind,
    value: u32,
    field: &str,
    conditions: &mut Vec<Condition>,
) {
    if !kind.is_molecule() {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!("{field} is not supported by the {kind} harness; only molecule supports it"),
        ));
    } else if value == 0 {
        conditions.push(not_ready(
            ConditionReason::HarnessUnsupported,
            format!("{field} must be positive"),
        ));
    }
}

/// What a molecule agent declares that a wasm run cannot serve (SPEC-0003
/// §10), one message per refusal.
///
/// A molecule run has no network of its own: models, MCP tools, HTTP egress,
/// S3 access and git remotes are host imports and built-in tools the runner
/// serves from the grants, and tunnel grants are dialed by the swarm sandbox
/// pod's `tunnel` peer container via `daimyo-sidecar tunnel`. Only grant kinds
/// with no molecule path (such as `kubernetes`) remain refused.
fn molecule_unsupported(agent: &AgentSpec, harness: &HarnessSpec) -> Vec<String> {
    let mut refused = Vec::new();
    if harness.image.is_some() {
        refused.push(
            "takes its component from the server's pinned map; harness.image is not supported"
                .to_owned(),
        );
    }
    if harness.tools.web.enabled() {
        refused.push("has no web tools; grant an MCP server instead of tools.web".to_owned());
    }
    for grant in &agent.grants {
        if grant.kubernetes.is_some() {
            refused.push(format!(
                "cannot use kubernetes grant {:?}: only model, git, http, mcp, s3 and tunnel grants reach a molecule run",
                grant.name
            ));
        }
    }
    if agent.mounts.iter().any(|mount| !mount.read_only) {
        refused.push("does not support read-write mounts (only read-only mounts)".to_owned());
    }
    refused
}

/// The rendered document from its resolved parts.
fn document(
    agent: &AgentSpec,
    harness: &HarnessSpec,
    operations: &[CompiledOperation],
    system_prompt: Option<String>,
    skills: Map<String, Value>,
    agents: Map<String, Value>,
) -> Value {
    let rendered_operations: Vec<Value> = operations
        .iter()
        .map(|compiled| {
            let declared = agent
                .operations
                .iter()
                .find(|operation| operation.name == compiled.name);
            let mut operation = json!({
                "name": compiled.name,
                "inputSchema": compiled.input_schema,
                "outputSchema": compiled.output_schema,
                // A declared output schema makes the harness answer in JSON;
                // otherwise the result is `{text}`.
                "structured": declared.is_some_and(|operation| operation.output_schema.is_some()),
            });
            if let Some(template) =
                declared.and_then(|operation| operation.prompt_template.as_ref())
            {
                operation["promptTemplate"] = Value::String(template.clone());
            }
            if let Some(ov) = declared
                .and_then(|operation| operation.harness.as_ref())
                .filter(|ov| !ov.is_empty())
            {
                operation["harness"] =
                    serde_json::to_value(ov).expect("operation harness override serializes");
            }
            operation
        })
        .collect();

    let mut document = json!({
        "kind": harness.kind,
        "model": harness.primary_model(),
        // `{"bash": true | {"policy": …, "when"?}, …}`: the runner turns each
        // group into CLI flags and, for `ask`/`auto`, a permission hook (§9.4).
        "tools": serde_json::to_value(&harness.tools).expect("harness tools serialize"),
        "operations": rendered_operations,
    });
    // Derive dependencies from the pinned grants. No user-maintained list,
    // and no assumptions about which individual tools a turn will use.
    let required: Vec<_> = agent
        .grants
        .iter()
        .filter(|grant| grant.mcp.as_ref().is_some_and(|mcp| !mcp.optional))
        .map(|grant| &grant.name)
        .collect();
    if !required.is_empty() {
        document["requiredMcpServers"] = json!(required);
    }
    let on_demand: Vec<_> = agent
        .grants
        .iter()
        .filter(|grant| grant.mcp.as_ref().is_some_and(|mcp| mcp.on_demand))
        .map(|grant| &grant.name)
        .collect();
    if !on_demand.is_empty() {
        document["onDemandMcpServers"] = json!(on_demand);
    }
    if let Some(sessions) = agent
        .sessions
        .as_ref()
        .filter(|sessions| sessions.background_jobs)
    {
        document["backgroundJobs"] = json!({
            "enabled": true,
            "budgetUsd": sessions.budget_usd,
        });
    }
    // A harness CLI reads no Daimyo contract, so its prompt names the mounts:
    // which directories are memory, what each is for, and which are read-only
    // (§11c.3).
    // The mounted claims are named the same way, after the memory (§11c.4).
    let note = [
        daimyo_types::memory::prompt_note(&agent.memory),
        daimyo_types::mounts::prompt_note(&agent.mounts),
    ]
    .into_iter()
    .flatten()
    .reduce(|notes, note| notes + &note);
    let prompt = match (system_prompt, note) {
        (Some(prompt), Some(note)) => Some(format!("{prompt}{note}")),
        (Some(prompt), None) => Some(prompt),
        (None, Some(note)) => Some(note.trim_start().to_owned()),
        (None, None) => None,
    };
    if let Some(prompt) = prompt {
        document["systemPrompt"] = Value::String(prompt);
    }
    if harness.system_prompt_mode == SystemPromptMode::Replace {
        document["systemPromptMode"] = Value::String("replace".to_owned());
    }
    if let Some(timezone) = &harness.timezone {
        document["timezone"] = Value::String(timezone.clone());
    }
    if !skills.is_empty() {
        document["skills"] = Value::Object(skills);
        let has_op_only_skills = agent.operations.iter().any(|op| {
            op.harness
                .as_ref()
                .and_then(|ov| ov.skills.as_ref())
                .is_some_and(|op_skills| op_skills.iter().any(|s| !harness.skills.contains(s)))
        });
        if has_op_only_skills {
            document["defaultSkills"] = json!(harness.skills);
        }
    }
    if !agents.is_empty() {
        document["agents"] = Value::Object(agents);
    }
    if let Some(max_turns) = harness.max_turns {
        document["maxTurns"] = json!(max_turns);
    }
    for (name, value) in [
        ("childMaxTurns", harness.child_max_turns),
        ("answerRepairAttempts", harness.answer_repair_attempts),
        ("maxIdenticalFailures", harness.max_identical_failures),
    ] {
        if let Some(value) = value {
            document[name] = json!(value);
        }
    }
    if let Some(temperature) = harness.temperature {
        document["temperature"] = json!(temperature);
    }
    if let Some(effort) = &harness.reasoning_effort {
        document["reasoningEffort"] = Value::String(effort.clone());
    }
    if let Some(plan) = harness.plan {
        document["plan"] = json!(plan);
    }
    // Resolve the default before minting so task keys include the router only
    // when the agent already grants access to it.
    const DEFAULT_DECISION: &str = "gemini/gemini-decision-2";
    let mut models = harness.models.clone();
    if harness.kind.is_molecule()
        && models.decision.is_none()
        && model_is_granted(agent, DEFAULT_DECISION)
    {
        models.decision = Some(DEFAULT_DECISION.into());
    }
    // Keep the pinned document usable by existing runners. The broker's
    // alias-keyed chat chains cannot distinguish roles sharing an alias.
    let mut slots = Map::new();
    for (slot, alias) in models.filled() {
        slots.insert(slot.as_str().into(), json!(alias));
    }
    if !slots.is_empty() {
        document["models"] = Value::Object(slots);
    }
    if !harness.primary_fallbacks().is_empty() {
        document["fallbackModels"] = json!(harness.primary_fallbacks());
    }
    if harness.kind.is_molecule() {
        for (role, route) in models.routes() {
            if role != "primary" && !route.fallbacks().is_empty() {
                document["roleFallbacks"][role] = json!(route.fallbacks());
            }
        }
        let mut grants = BTreeMap::new();
        for grant in &agent.grants {
            if let Some(model) = &grant.model {
                for alias in &model.models {
                    grants.entry(alias.as_str()).or_insert(&grant.name);
                }
            }
        }
        if let Some(alias) = models.decision.as_ref()
            && let Some(name) = grants.get(alias.model())
        {
            document["decisionGrant"] = json!(name);
        }
        if grants
            .values()
            .any(|name| Some(name) != grants.values().next())
        {
            document["modelGrants"] = json!(grants);
        }
    }
    json!({ "harness": document })
}

/// The files of skill `name`: `relative path -> text` under `skills/<name>/`.
fn skill_files(bundle: &Value, name: &str) -> Result<Map<String, Value>, String> {
    if !is_path_segment(name) {
        return Err(format!("skill name {name:?} is not a single path segment"));
    }
    let prefix = format!("skills/{name}/");
    let mut files = Map::new();
    if let Some(entries) = bundle.get(BUNDLE_FILES_KEY).and_then(Value::as_object) {
        for (path, content) in entries {
            let Some(relative) = path.strip_prefix(&prefix) else {
                continue;
            };
            if !relative.split('/').all(is_path_segment) {
                return Err(format!(
                    "skill {name}: file path {path:?} is not a relative path"
                ));
            }
            let Some(text) = content.as_str() else {
                return Err(format!("skill {name}: file {path:?} is not a string"));
            };
            files.insert(relative.to_owned(), Value::String(text.to_owned()));
        }
    }
    if !files.contains_key("SKILL.md") {
        return Err(format!(
            "skill {name}: the config bundle has no {BUNDLE_FILES_KEY}.\"skills/{name}/SKILL.md\""
        ));
    }
    Ok(files)
}

/// The text of agent definition `name`: `files."agents/<name>.md"`.
///
/// `pinned` is whether the Agent references a ConfigBundle at all, which
/// only decides how a missing file is explained.
fn agent_definition(pinned: bool, bundle: &Value, name: &str) -> Result<String, String> {
    if !is_path_segment(name) {
        return Err(format!("agent {name:?} is not a single path segment"));
    }
    let path = format!("agents/{name}.md");
    let entry = bundle
        .get(BUNDLE_FILES_KEY)
        .and_then(Value::as_object)
        .and_then(|files| files.get(&path));
    match entry {
        Some(Value::String(text)) => Ok(text.clone()),
        Some(_) => Err(format!("agent {name}: file {path:?} is not a string")),
        None if !pinned => Err(format!(
            "agent {name}: harness.agents needs spec.config to pin a config bundle holding {BUNDLE_FILES_KEY}.\"{path}\""
        )),
        None => Err(format!(
            "agent {name}: the config bundle has no {BUNDLE_FILES_KEY}.\"{path}\""
        )),
    }
}

/// A non-empty path segment that is neither `.` nor `..`.
fn is_path_segment(segment: &str) -> bool {
    !segment.is_empty() && segment != "." && segment != ".." && !segment.contains(['/', '\\'])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_files_collects_the_skill_directory() {
        let bundle = json!({
            "files": {
                "skills/deep-research/SKILL.md": "# Deep research",
                "skills/deep-research/refs/sources.md": "- arxiv",
                "skills/other/SKILL.md": "# Other",
                "prompt.md": "unrelated"
            }
        });
        let files = skill_files(&bundle, "deep-research").unwrap();
        assert_eq!(
            Value::Object(files),
            json!({"SKILL.md": "# Deep research", "refs/sources.md": "- arxiv"})
        );
    }

    #[test]
    fn agent_definition_reads_the_bundle_file() {
        let bundle = json!({"files": {"agents/scout.md": "---\nname: scout\n---\nRun it."}});
        assert_eq!(
            agent_definition(true, &bundle, "scout").unwrap(),
            "---\nname: scout\n---\nRun it."
        );
        let missing = agent_definition(true, &bundle, "other").unwrap_err();
        assert!(missing.contains("agents/other.md"), "{missing}");
        let unpinned = agent_definition(false, &json!({}), "scout").unwrap_err();
        assert!(unpinned.contains("spec.config"), "{unpinned}");
        assert!(agent_definition(true, &bundle, "../scout").is_err());
        let not_text = json!({"files": {"agents/scout.md": 3}});
        assert!(
            agent_definition(true, &not_text, "scout")
                .unwrap_err()
                .contains("not a string")
        );
    }

    #[test]
    fn skill_without_skill_md_or_escaping_paths_is_rejected() {
        let missing = json!({"files": {"skills/x/notes.md": "n"}});
        assert!(skill_files(&missing, "x").unwrap_err().contains("SKILL.md"));
        let escaping = json!({"files": {"skills/x/SKILL.md": "s", "skills/x/../../etc": "e"}});
        assert!(
            skill_files(&escaping, "x")
                .unwrap_err()
                .contains("not a relative path")
        );
        assert!(skill_files(&missing, "..").is_err());
    }
}
