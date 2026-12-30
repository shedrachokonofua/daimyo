//! The built-in platform agents (§11.5, §11c.3).
//!
//! Two agents belong to no project and need no `Agent` object, so every
//! project can use them:
//!
//! - `workflow-runner` runs script workflows. Its image is the server's
//!   `[harness.images].workflow-runner` entry, the same way a declarative
//!   harness agent compiles onto its kind's image (§6.3), except that the
//!   server owns this image, so it carries no attestation gate.
//! - `dreamer` consolidates a memory store (§11c.3). It is a claude-code
//!   harness agent on the server's own claude-code image, run on the server's
//!   `[memory] dreamerModel` under a model grant capped at
//!   `[memory] dreamerBudgetUsd`, with a system prompt the server ships and
//!   the file tools it reads its input with.
//!
//! Their names are reserved: an `Agent` may not use them, because the one
//! platform row per org is the one every project resolves to.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use daimyo_types::crd::{
    AgentSpec, Duration, EndpointSpec, FreeformJson, GrantSpec, HarnessKind, HarnessSpec,
    HarnessTools, ModelGrant, OperationSpec, PromptSource, ResourceRequests, Resources,
    RevisionRef, SchemaRef,
};
use daimyo_types::ids::{OperationName, ProjectName};
use daimyo_types::tool_policy::HarnessTool;

/// The name of the built-in runner agent (§11.5).
pub const RUNNER_AGENT: &str = "workflow-runner";

/// The name of the built-in dreamer agent (§11c.3).
pub const DREAMER_AGENT: &str = "dreamer";

/// The name of the built-in agent that checks a dream's candidate set for
/// lost facts before it can be applied (§11c.3).
pub const CHECKER_AGENT: &str = "memory-checker";

/// The name of the built-in agent that notes what a namespace's new
/// conversations add, for its journal (§11c.3).
pub const OBSERVER_AGENT: &str = "memory-observer";

/// The runner's operation: the script job.
const RUNNER_OPERATION: &str = "job";

/// The dreamer's operation: consolidate one store.
pub const DREAMER_OPERATION: &str = "dream";

/// The checker's operation: find what a candidate set loses.
pub const CHECKER_OPERATION: &str = "check";

/// The observer's operation: note what conversations add.
pub const OBSERVER_OPERATION: &str = "observe";

/// The project the built-in agents' rows are filed under. They belong to no
/// project: a run or dream in any project resolves to them.
const PLATFORM_PROJECT: &str = "platform";

/// The dreamer's system prompt, shipped with the server (§11c.3).
const DREAMER_PROMPT: &str = include_str!("dreamer_prompt.txt");

/// The checker's system prompt, shipped with the server (§11c.3).
const CHECKER_PROMPT: &str = include_str!("checker_prompt.txt");

/// The observer's system prompt, shipped with the server (§11c.3).
const OBSERVER_PROMPT: &str = include_str!("observer_prompt.txt");

/// The turns a dreamer may take. It reads every document and conversation
/// file, a long one in several reads, keeps notes and writes each changed
/// document before it answers, so the limit only stops a dreamer that loops.
const DREAMER_MAX_TURNS: u32 = 2000;

/// How long one dream may run. The default of an operation is too short for
/// a store with a week of conversations to read.
const DREAMER_DEADLINE: &str = "4h";

/// Namespaced internal agent name reserved for durable `mode=command` tasks (§8.6).
/// Uses a `daimyo-internal-` prefix so existing orgs with a user agent named
/// `command-runner` are unaffected (review round 2 §1.7).
pub const COMMAND_RUNNER_AGENT: &str = "daimyo-internal-command-runner";
/// Operation name reserved for command tasks (§8.6).
pub const COMMAND_RUNNER_OPERATION: &str = "exec";
/// Internal command protocol version stored as `tasks.revision` for command tasks (§8.6).
pub const COMMAND_RUNNER_REVISION: &str = "r-1";

/// Whether `name` is the name of a platform agent. Such names are reserved:
/// an `Agent` cannot use them.
pub fn is_platform_agent(name: &str) -> bool {
    name == RUNNER_AGENT
        || name == DREAMER_AGENT
        || name == CHECKER_AGENT
        || name == OBSERVER_AGENT
        || name == COMMAND_RUNNER_AGENT
}

/// Whether `name` is one of the built-in memory agents (§11c.3): the
/// dreamer, the checker or the observer. Their tasks carry a namespace's
/// memory, which the baseline policy `baseline-memory-agent-task` names them
/// for by their home prefix.
pub fn is_memory_agent(name: &str) -> bool {
    name == DREAMER_AGENT || name == CHECKER_AGENT || name == OBSERVER_AGENT
}

/// The spec of the built-in runner compiled onto `image` (§11.5).
///
/// One `job` operation whose input is the document the engine sends
/// (`runner_input`), whose output is whatever the script returns, and no
/// grants: the runner reaches the Daimyo API through the sidecar's contract
/// environment, and every agent call it makes runs under the workflow run's
/// own principal, not the runner's.
pub fn runner_spec(image: &str, deadline: std::time::Duration) -> AgentSpec {
    let deadline_secs = deadline.as_secs().max(1);
    AgentSpec {
        requirements: Vec::new(),
        trust: Default::default(),
        project: ProjectName::new(PLATFORM_PROJECT).expect("platform project name is valid"),
        description: Some("Runs script workflows (spec §11.5).".to_owned()),
        contract: "v1".to_owned(),
        image: Some(image.to_owned()),
        harness: None,
        resources: Resources::default(),
        operations: vec![OperationSpec {
            name: OperationName::new(RUNNER_OPERATION).expect("job is a valid operation name"),
            input_schema: Some(SchemaRef::Inline(FreeformJson(runner_input_schema()))),
            output_schema: Some(SchemaRef::Inline(FreeformJson(json!({})))),
            deadline: Some(Duration::from_secs(deadline_secs)),
            prompt_template: None,
            harness: None,
        }],
        config: None,
        grants: Vec::new(),
        sandboxes: Vec::new(),
        calls: Vec::new(),
        triggers: Vec::new(),
        schedules: Vec::new(),
        endpoints: BTreeMap::from([(
            "stable".to_owned(),
            EndpointSpec {
                revision: RevisionRef::Latest,
                weight: None,
            },
        )]),
        sessions: None,
        durability: None,
        memory: Vec::new(),
        mounts: Vec::new(),
        git: None,
    }
}

/// The spec of the built-in dreamer (§11c.3).
///
/// A claude-code harness agent running `model`, the server's `[memory]
/// dreamerModel`, with one model grant for that model capped at `budget_usd`.
/// Its one operation takes the index of a dream's files
/// (`dream_input_schema`) and answers with a candidate version set
/// (`dream_output_schema`). The documents and conversations are files under
/// `/workspace/inputs`, so its one tool group is `files`: it reads them, and
/// keeps its notes and drafts in its workspace, which outlive its context.
pub fn dreamer_spec(model: &str, budget_usd: f64) -> AgentSpec {
    memory_agent_spec(
        "Consolidates a memory store (spec §11c.3).",
        DREAMER_PROMPT,
        DREAMER_OPERATION,
        dream_input_schema(),
        dream_output_schema(),
        model,
        budget_usd,
    )
}

/// The spec of the built-in checker (§11c.3).
///
/// The dreamer's twin: the same harness, model, budget, tools and limits,
/// with its own prompt. Its one operation takes the index of a store's
/// documents and a candidate set (`check_input_schema`) and answers with the
/// facts the candidate set loses (`check_output_schema`).
pub fn checker_spec(model: &str, budget_usd: f64) -> AgentSpec {
    memory_agent_spec(
        "Finds what a memory dream's candidate set loses (spec §11c.3).",
        CHECKER_PROMPT,
        CHECKER_OPERATION,
        check_input_schema(),
        check_output_schema(),
        model,
        budget_usd,
    )
}

/// The spec of the built-in observer (§11c.3).
///
/// The same harness, tools and limits as the dreamer, on its own `model`
/// (`[memory] observerModel`) and budget: it runs after every conversation,
/// so it is given a faster model than the nightly dream. Its one operation
/// takes the index a dream takes (`dream_input_schema`) and answers with
/// journal entries (`observe_output_schema`).
pub fn observer_spec(model: &str, budget_usd: f64) -> AgentSpec {
    memory_agent_spec(
        "Notes what a memory store's new conversations add (spec §11c.3).",
        OBSERVER_PROMPT,
        OBSERVER_OPERATION,
        dream_input_schema(),
        observe_output_schema(),
        model,
        budget_usd,
    )
}

/// The spec the dreamer and the checker share: a claude-code harness agent
/// with the `files` tool group, one model grant and one operation.
fn memory_agent_spec(
    description: &str,
    prompt: &str,
    operation: &str,
    input_schema: Value,
    output_schema: Value,
    model: &str,
    budget_usd: f64,
) -> AgentSpec {
    AgentSpec {
        requirements: Vec::new(),
        trust: Default::default(),
        project: ProjectName::new(PLATFORM_PROJECT).expect("platform project name is valid"),
        description: Some(description.to_owned()),
        contract: "v1".to_owned(),
        image: None,
        harness: Some(HarnessSpec {
            kind: HarnessKind::ClaudeCode,
            image: None,
            model: model.to_owned(),
            system_prompt: Some(PromptSource::Inline(prompt.to_owned())),
            system_prompt_mode: Default::default(),
            timezone: None,
            skills: Vec::new(),
            agents: Vec::new(),
            tools: HarnessTools {
                files: HarnessTool::Toggle(true),
                ..HarnessTools::default()
            },
            max_turns: Some(DREAMER_MAX_TURNS),
            child_max_turns: None,
            answer_repair_attempts: None,
            max_identical_failures: None,
            temperature: None,
            reasoning_effort: None,
            plan: None,
            models: Default::default(),
            fallback_models: Vec::new(),
        }),
        // These agents read files and wait on their model: they ask the
        // scheduler for little and keep the default limits. Asking for the
        // whole limit left a nightly dream unschedulable on a full cluster,
        // where it failed to start.
        resources: Resources {
            requests: Some(ResourceRequests {
                cpu: Some("100m".to_owned()),
                memory: Some("512Mi".to_owned()),
            }),
            ..Resources::default()
        },
        operations: vec![OperationSpec {
            name: OperationName::new(operation).expect("a valid operation name"),
            input_schema: Some(SchemaRef::Inline(FreeformJson(input_schema))),
            output_schema: Some(SchemaRef::Inline(FreeformJson(output_schema))),
            deadline: Some(Duration::parse(DREAMER_DEADLINE).expect("the deadline parses")),
            prompt_template: None,
            harness: None,
        }],
        config: None,
        grants: vec![GrantSpec {
            name: "models".to_owned(),
            model: Some(ModelGrant {
                models: vec![model.to_owned()],
                budget_usd: Some(budget_usd),
                gateway: false,
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        triggers: Vec::new(),
        schedules: Vec::new(),
        endpoints: BTreeMap::from([(
            "stable".to_owned(),
            EndpointSpec {
                revision: RevisionRef::Latest,
                weight: None,
            },
        )]),
        sessions: None,
        durability: None,
        memory: Vec::new(),
        mounts: Vec::new(),
        git: None,
    }
}

/// The JSON Schema of the checker's input: the index `check_input` builds in
/// `daimyo-engine` (§11c.3).
fn check_input_schema() -> Value {
    json!({
        "type": "object",
        "required": ["store", "project", "dir", "documents", "proposed"],
        "properties": {
            "store": {"type": "string"},
            "project": {"type": "string"},
            "dir": {"type": "string"},
            "documents": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path", "file"],
                    "properties": {
                        "path": {"type": "string"},
                        "file": {"type": "string"},
                        "origin": {"enum": ["user", "derived"]}
                    }
                }
            },
            "proposed": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path", "action"],
                    "properties": {
                        "path": {"type": "string"},
                        "action": {"enum": ["write", "delete"]},
                        "file": {"type": "string"}
                    }
                }
            },
            "conversations": {"type": "array"},
            "instructions": {"type": "string"}
        }
    })
}

/// The JSON Schema of the observer's answer: `{entries, error?}`. `entries`
/// is the list `[{text, date, kind, about, conversation, unverified}]`, or
/// the file the observer kept it in, one entry a line, which the harness
/// reads in as text (§6.3): a day of long conversations is more entries than
/// one answer holds.
fn observe_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["entries"],
        "properties": {
            "entries": {"anyOf": [
                {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["text"],
                        "properties": {
                            "text": {"type": "string", "minLength": 1},
                            "date": {"type": "string"},
                            "kind": {"type": "string"},
                            "about": {"type": "array", "items": {"type": "string"}},
                            "conversation": {"type": "string"},
                            "ref": {"type": "string"},
                            "modality": {"enum": ["stated", "considering", "owns", "prefers", "retracted"]},
                            "scope": {"enum": ["one-off", "standing"]},
                            "quote": {"type": "string"},
                            "unverified": {"type": "boolean"}
                        }
                    }
                },
                {"type": "string"},
                {
                    "type": "object",
                    "required": ["$file"],
                    "properties": {"$file": {"type": "string"}},
                    "additionalProperties": false
                }
            ]},
            "error": {"type": "string"}
        }
    })
}

/// The JSON Schema of the checker's answer: `{lost: [{path, line, fact}],
/// error?}`, the facts the candidate set loses, or why it could not check.
fn check_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["lost", "ledger"],
        "properties": {
            "lost": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path", "fact"],
                    "properties": {
                        "path": {"type": "string", "minLength": 1},
                        "line": {"type": "integer", "minimum": 1},
                        "fact": {"type": "string"}
                    }
                }
            },
            "ungrounded": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path", "claim", "reason"],
                    "properties": {
                        "path": {"type": "string", "minLength": 1},
                        "claim": {"type": "string"},
                        "ref": {"type": "string"},
                        "reason": {"type": "string"}
                    }
                }
            },
            // The checker's row for every line it read, as text or as the
            // file it kept them in, which the harness reads in (§6.3).
            "ledger": {"anyOf": [
                {"type": "string"},
                {
                    "type": "object",
                    "required": ["$file"],
                    "properties": {"$file": {"type": "string"}},
                    "additionalProperties": false
                }
            ]},
            "error": {"type": "string"}
        }
    })
}

/// The JSON Schema of the runner's input: the document `runner_input` builds
/// in `daimyo-workflow`.
fn runner_input_schema() -> Value {
    json!({
        "type": "object",
        "required": [
            "workflowRunId", "language", "source", "phases", "concurrency",
            "input", "seed", "startedAt"
        ],
        "properties": {
            "workflowRunId": {"type": "string"},
            "language": {"enum": ["typescript", "python"]},
            "source": {"type": "string"},
            "phases": {"type": ["array", "null"], "items": {"type": "string"}},
            "concurrency": {"type": "integer", "minimum": 1},
            "input": {},
            "seed": {"type": "string"},
            "startedAt": {"type": "string"}
        }
    })
}

/// The JSON Schema of the dreamer's input: the index `dream_input` builds in
/// `daimyo-engine` (§11c.3). It says where the dream's files are; the
/// documents and conversations themselves are those files.
fn dream_input_schema() -> Value {
    json!({
        "type": "object",
        "required": ["store", "project", "dir", "documents", "conversations"],
        "properties": {
            "store": {"type": "string"},
            "project": {"type": "string"},
            "now": {"type": "string"},
            "since": {"type": "string"},
            "instructions": {"type": "string"},
            "truncated": {"type": "boolean"},
            "dir": {"type": "string"},
            "documents": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path", "file"],
                    "properties": {
                        "path": {"type": "string"},
                        "file": {"type": "string"},
                        "origin": {"enum": ["user", "derived"]},
                        "updatedAt": {"type": "string"},
                        "bytes": {"type": "integer"}
                    }
                }
            },
            "conversations": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["file"],
                    "properties": {
                        "file": {"type": "string"},
                        "kind": {"type": "string"},
                        "id": {"type": "string"},
                        "at": {"type": ["string", "null"]},
                        "turns": {"type": "integer"},
                        "bytes": {"type": "integer"}
                    }
                }
            }
        }
    })
}

/// The JSON Schema of the dreamer's answer: `{candidates: [{path, action,
/// content?, note?}], error?}`, the candidate version set the engine records,
/// or why the dreamer could not produce one.
fn dream_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["candidates"],
        "properties": {
            "candidates": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path", "action"],
                    "properties": {
                        "path": {"type": "string", "minLength": 1},
                        "action": {"enum": ["write", "delete"]},
                        // The text, or a file of the workspace that holds
                        // it, which the harness reads in (§6.3): several
                        // documents do not fit one model reply.
                        "content": {"anyOf": [
                            {"type": "string"},
                            {
                                "type": "object",
                                "required": ["$file"],
                                "properties": {"$file": {"type": "string"}},
                                "additionalProperties": false
                            }
                        ]},
                        "note": {"type": "string"}
                    }
                }
            },
            "error": {"type": "string"}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runner_spec_sets_configured_operation_deadline() {
        let twenty_four_hours = std::time::Duration::from_secs(24 * 3600);
        let spec = runner_spec(
            "registry.example/workflow-runner@sha256:0000",
            twenty_four_hours,
        );
        assert_eq!(spec.operations.len(), 1);
        assert_eq!(spec.operations[0].name.as_str(), RUNNER_OPERATION);
        assert_eq!(
            spec.operations[0].deadline,
            Some(Duration::from_secs(24 * 3600))
        );
    }
}

#[cfg(test)]
mod prompt_invariant_tests {
    use super::*;

    #[test]
    fn observer_prompt_requires_provenance_modality_scope_and_quote() {
        for needle in [
            "conv:<id>#t<n>",
            "modality",
            "stated",
            "considering",
            "owns",
            "prefers",
            "retracted",
            "scope",
            "one-off",
            "standing",
            "quote",
            "Never upgrade `considering`",
            "Never upgrade `one-off`",
        ] {
            assert!(
                OBSERVER_PROMPT.contains(needle),
                "observer prompt missing required invariant: {needle}"
            );
        }
    }

    #[test]
    fn dreamer_prompt_enforces_l2_pointer_index_episodes_and_origin_protection() {
        for needle in [
            "recall_search",
            "recall_list",
            "recall_read",
            "recall_query",
            "episodes.md",
            "conv:<id>#t<n>",
            "origin: user",
            "Single home per fact",
            "Replace in place",
            "Avoid growing net store size",
        ] {
            assert!(
                DREAMER_PROMPT.contains(needle),
                "dreamer prompt missing required invariant: {needle}"
            );
        }
    }

    #[test]
    fn checker_prompt_verifies_retention_origin_and_claim_grounding() {
        for needle in [
            "origin: user",
            "conv:<id>#t<n>",
            "modality collapse",
            "scope inflation",
            "ungrounded",
        ] {
            assert!(
                CHECKER_PROMPT.contains(needle),
                "checker prompt missing required invariant: {needle}"
            );
        }
    }

    #[test]
    fn memory_prompts_remain_domain_agnostic() {
        for (name, prompt) in [
            ("observer", OBSERVER_PROMPT),
            ("dreamer", DREAMER_PROMPT),
            ("checker", CHECKER_PROMPT),
        ] {
            let lower = prompt.to_ascii_lowercase();
            for forbidden in ["oura", "mounjaro", "dentist", "shdrch", "karen"] {
                assert!(
                    !lower.contains(forbidden),
                    "{name} prompt leaked domain-specific term: {forbidden}"
                );
            }
        }
    }

    #[test]
    fn command_runner_uses_namespaced_internal_name_not_user_agent_name() {
        assert!(!is_platform_agent("command-runner"));
        assert!(is_platform_agent(COMMAND_RUNNER_AGENT));
        assert!(COMMAND_RUNNER_AGENT.starts_with("daimyo-internal-"));
        assert!(daimyo_types::ids::AgentName::new(COMMAND_RUNNER_AGENT).is_ok());
    }
}
