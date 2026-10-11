//! The built-in `workflow-runner` agent (§11.5).
//!
//! Script workflows run their script as the `job` of one platform agent that
//! every project can use without an `Agent` object. Its image is the server's
//! `[harness.images]` entry `workflow-runner`, the same way a declarative
//! harness agent compiles onto its kind's image (§6.3), except that the server
//! owns this image, so it carries no attestation gate. Its name is reserved:
//! an `Agent` may not use it, because the one platform row per org is the
//! runner every project resolves to.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use daimyo_types::crd::{
    AgentSpec, EndpointSpec, FreeformJson, OperationSpec, Resources, RevisionRef, SchemaRef,
};
use daimyo_types::ids::{OperationName, ProjectName};

/// The name of the built-in runner agent (§11.5).
pub const RUNNER_AGENT: &str = "workflow-runner";

/// The runner's operation: the script job.
const RUNNER_OPERATION: &str = "job";

/// The project the built-in agent's row is filed under. The agent belongs to
/// no project: a run in any project resolves to it.
const PLATFORM_PROJECT: &str = "platform";

/// Whether `name` is the name of a platform agent. Such names are reserved:
/// an `Agent` cannot use them.
pub fn is_platform_agent(name: &str) -> bool {
    name == RUNNER_AGENT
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
