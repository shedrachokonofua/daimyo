//! Outcomes: grading a task's result against a rubric (§6.4).
//!
//! A task or session turn may carry an [`OutcomeRequest`]. After the agent
//! returns a result, the engine runs the named grader and, while the grade
//! fails and iterations remain, sends the feedback back for another attempt.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::{AgentName, OperationName, ProjectName, TaskId};

/// How many times the agent may attempt a result before a failing grade ends
/// the task (§6.4). One iteration is one attempt plus its grade.
pub const MAX_ITERATIONS_DEFAULT: u32 = 3;

/// The most iterations a request may ask for (§17).
pub const MAX_ITERATIONS_CAP: u32 = 10;

/// The largest rubric, in bytes (§17).
pub const RUBRIC_MAX_BYTES: usize = 64 * 1024;

/// The built-in grader's project (§6.4.1).
pub const BUILTIN_GRADER_PROJECT: &str = "grader";
/// The built-in grader's agent (§6.4.1).
pub const BUILTIN_GRADER_AGENT: &str = "grader";
/// The built-in grader's operation (§6.4.1).
pub const BUILTIN_GRADER_OPERATION: &str = "grade";

/// A rubric as the caller sent it: inline markdown, or a ConfigMap key in the
/// org's config namespace (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RubricSource {
    /// The rubric markdown itself.
    Inline(String),
    /// `{configMap, key}` resolved at admission.
    ConfigMap {
        /// ConfigMap name.
        #[serde(rename = "configMap")]
        config_map: String,
        /// Key inside the ConfigMap.
        key: String,
    },
}

/// The grader an outcome names (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraderRef {
    /// Project the grader agent belongs to.
    pub project: ProjectName,
    /// The grader agent.
    pub agent: AgentName,
    /// The grader operation, whose output is the grade.
    pub operation: OperationName,
}

impl GraderRef {
    /// Parses `<agent>.<operation>` in `default_project`, or
    /// `<project>/<agent>.<operation>`.
    pub fn parse(text: &str, default_project: &ProjectName) -> Result<Self, String> {
        let (project, rest) = match text.split_once('/') {
            Some((project, rest)) => (
                project
                    .parse()
                    .map_err(|err: crate::ids::IdError| err.to_string())?,
                rest,
            ),
            None => (default_project.clone(), text),
        };
        let (agent, operation) = rest.split_once('.').ok_or_else(|| {
            format!("grader {text:?} must be <agent>.<operation> or <project>/<agent>.<operation>")
        })?;
        Ok(Self {
            project,
            agent: agent
                .parse()
                .map_err(|err: crate::ids::IdError| err.to_string())?,
            operation: operation
                .parse()
                .map_err(|err: crate::ids::IdError| err.to_string())?,
        })
    }
}

/// An outcome as the caller requested it, before resolution (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutcomeRequest {
    /// The rubric to grade against.
    pub rubric: RubricSource,
    /// The grader to run; absent means the org's built-in grader (§6.4.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grader: Option<String>,
    /// How many attempts the agent gets. Defaults to 3, capped at 10.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_iterations: Option<u32>,
}

/// An outcome as stored on the task: the rubric resolved, the grader named,
/// and how many attempts are already spent (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedOutcome {
    /// The rubric markdown.
    pub rubric: String,
    /// The grader that scores each attempt.
    pub grader: GraderRef,
    /// Attempts allowed in total.
    pub max_iterations: u32,
    /// Attempts already spent. A fresh request stores 0; a follow-up stores
    /// how many came before it.
    pub iteration: u32,
    /// The task the grades and the final verdict fold back to: the caller's
    /// task on a follow-up, absent on the task the API returned (§6.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<TaskId>,
    /// Agent events the turn had recorded before its latest attempt began: a
    /// reattach to that attempt's stream skips them (§8.5). Zero before any retry.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub progress_before: u64,
}

impl ResolvedOutcome {
    /// Whether a failing grade may go back to the agent for another attempt.
    pub fn iterations_left(&self) -> bool {
        self.iteration + 1 < self.max_iterations
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// One criterion of a grade (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Criterion {
    /// Criterion name, as the rubric states it.
    pub name: String,
    /// Whether the result met it.
    pub passed: bool,
    /// The grader's explanation, when it gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// One grader verdict (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Grade {
    /// The attempt it scores, starting at 1.
    pub iteration: u32,
    /// Whether the result met the rubric.
    pub passed: bool,
    /// The per-criterion verdicts.
    pub criteria: Vec<Criterion>,
    /// The task the grader ran as.
    pub grader_task: String,
}

/// The feedback a failing grade sends back to the agent (§6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Feedback {
    /// The grade's verdict.
    pub passed: bool,
    /// The per-criterion verdicts.
    pub criteria: Vec<Criterion>,
    /// The attempt it scores.
    pub iteration: u32,
}

impl Grade {
    /// The feedback the agent receives for this grade.
    pub fn feedback(&self) -> Feedback {
        Feedback {
            passed: self.passed,
            criteria: self.criteria.clone(),
            iteration: self.iteration,
        }
    }
}

/// The grade object the grader must return (§6.4).
pub fn grade_schema() -> Value {
    serde_json::json!({
        "type": "object",
        "required": ["passed", "criteria"],
        "additionalProperties": false,
        "properties": {
            "passed": { "type": "boolean" },
            "criteria": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["name", "passed"],
                    "additionalProperties": false,
                    "properties": {
                        "name": { "type": "string" },
                        "passed": { "type": "boolean" },
                        "note": { "type": "string" }
                    }
                }
            }
        }
    })
}

/// The input the grader receives: `{rubric, result, artifacts}` (§6.4).
pub fn grader_input(rubric: &str, result: &Value, artifacts: &[String]) -> Value {
    serde_json::json!({
        "rubric": rubric,
        "result": result,
        "artifacts": artifacts.iter().map(|name| serde_json::json!({"name": name})).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_grader_ref_parses_both_shapes() {
        let project = ProjectName::new("marrow").unwrap();
        let same = GraderRef::parse("checker.grade", &project).unwrap();
        assert_eq!(same.project.as_str(), "marrow");
        assert_eq!(same.agent.as_str(), "checker");
        assert_eq!(same.operation.as_str(), "grade");
        let other = GraderRef::parse("qa/checker.grade", &project).unwrap();
        assert_eq!(other.project.as_str(), "qa");
        assert!(GraderRef::parse("checker", &project).is_err());
    }

    #[test]
    fn iterations_run_out_at_the_cap() {
        let outcome = ResolvedOutcome {
            rubric: "cite sources".to_owned(),
            grader: GraderRef::parse("checker.grade", &ProjectName::new("marrow").unwrap())
                .unwrap(),
            max_iterations: 2,
            iteration: 0,
            caller: None,
            progress_before: 0,
        };
        assert!(outcome.iterations_left());
        let spent = ResolvedOutcome {
            iteration: 1,
            ..outcome
        };
        assert!(!spent.iterations_left());
    }

    #[test]
    fn an_inline_rubric_and_a_config_map_ref_both_decode() {
        let inline: OutcomeRequest = serde_json::from_value(serde_json::json!({
            "rubric": "cite sources"
        }))
        .unwrap();
        assert!(matches!(inline.rubric, RubricSource::Inline(_)));
        let referenced: OutcomeRequest = serde_json::from_value(serde_json::json!({
            "rubric": {"configMap": "rubrics", "key": "cite.md"},
            "maxIterations": 5
        }))
        .unwrap();
        assert!(matches!(referenced.rubric, RubricSource::ConfigMap { .. }));
        assert_eq!(referenced.max_iterations, Some(5));
    }
}
