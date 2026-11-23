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

/// The runner's operation: the script job.
const RUNNER_OPERATION: &str = "job";

/// The dreamer's operation: consolidate one store.
pub const DREAMER_OPERATION: &str = "dream";

/// The project the built-in agents' rows are filed under. They belong to no
/// project: a run or dream in any project resolves to them.
const PLATFORM_PROJECT: &str = "platform";

/// The dreamer's system prompt, shipped with the server (§11c.3).
const DREAMER_PROMPT: &str = include_str!("dreamer_prompt.txt");

/// The turns a dreamer may take. It reads every document and conversation
/// file, a long one in several reads, keeps notes and writes each changed
/// document before it answers, so the limit only stops a dreamer that loops.
const DREAMER_MAX_TURNS: u32 = 2000;

/// How long one dream may run. The default of an operation is too short for
/// a store with a week of conversations to read.
const DREAMER_DEADLINE: &str = "4h";

/// Whether `name` is the name of a platform agent. Such names are reserved:
/// an `Agent` cannot use them.
pub fn is_platform_agent(name: &str) -> bool {
    name == RUNNER_AGENT || name == DREAMER_AGENT
}

/// The spec of the built-in runner compiled onto `image` (§11.5).
///
/// One `job` operation whose input is the document the engine sends
/// (`runner_input`), whose output is whatever the script returns, and no
/// grants: the runner reaches the Daimyo API through the sidecar's contract
/// environment, and every agent call it makes runs under the workflow run's
/// own principal, not the runner's.
pub fn runner_spec(image: &str) -> AgentSpec {
    AgentSpec {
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
            deadline: None,
            prompt_template: None,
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
    AgentSpec {
        trust: Default::default(),
        project: ProjectName::new(PLATFORM_PROJECT).expect("platform project name is valid"),
        description: Some("Consolidates a memory store (spec §11c.3).".to_owned()),
        contract: "v1".to_owned(),
        image: None,
        harness: Some(HarnessSpec {
            kind: HarnessKind::ClaudeCode,
            image: None,
            model: model.to_owned(),
            system_prompt: Some(PromptSource::Inline(DREAMER_PROMPT.to_owned())),
            skills: Vec::new(),
            agents: Vec::new(),
            tools: HarnessTools {
                files: HarnessTool::Toggle(true),
                ..HarnessTools::default()
            },
            max_turns: Some(DREAMER_MAX_TURNS),
            models: Default::default(),
        }),
        // The dreamer reads files and waits on its model: it asks the
        // scheduler for little and keeps the default limits. Asking for the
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
            name: OperationName::new(DREAMER_OPERATION).expect("dream is a valid operation name"),
            input_schema: Some(SchemaRef::Inline(FreeformJson(dream_input_schema()))),
            output_schema: Some(SchemaRef::Inline(FreeformJson(dream_output_schema()))),
            deadline: Some(Duration::parse(DREAMER_DEADLINE).expect("the deadline parses")),
            prompt_template: None,
        }],
        config: None,
        grants: vec![GrantSpec {
            name: "models".to_owned(),
            model: Some(ModelGrant {
                models: vec![model.to_owned()],
                budget_usd: Some(budget_usd),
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
    }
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
                        "content": {"type": "string"},
                        "note": {"type": "string"}
                    }
                }
            },
            "error": {"type": "string"}
        }
    })
}
