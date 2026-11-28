//! The rendered harness document a molecule revision carries (§6.3), and the
//! prompt a turn's input becomes.
//!
//! The document is the revision's config bundle: `{"harness": {kind, model,
//! systemPrompt?, skills?, tools, maxTurns?, operations}}`. The prompt rules
//! are the TypeScript harness runner's (`sdk/typescript/.../harness/prompt.ts`),
//! so a task reads the same to a molecule agent as to a CLI harness.

use std::collections::BTreeMap;

use daimyo_types::contract::{SessionHistoryEntry, SessionRole};
use daimyo_types::jobs::{JobDelivery, JobMode, JobState};
use serde::Deserialize;
use serde_json::{Map, Value};

/// The harness document of one revision.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessDoc {
    /// The model alias the model grant allows.
    pub model: String,
    /// The agent's system prompt, memory note included.
    #[serde(default)]
    pub system_prompt: Option<String>,
    /// Whether `system_prompt` appends to or replaces the built-in frame.
    #[serde(default)]
    pub system_prompt_mode: daimyo_types::crd::SystemPromptMode,
    /// Optional IANA timezone propagated as `TZ` to the agent and commands.
    #[serde(default)]
    pub timezone: Option<String>,
    /// Skill name -> (relative path -> text).
    #[serde(default)]
    pub skills: BTreeMap<String, BTreeMap<String, String>>,
    /// The built-in tool groups.
    #[serde(default)]
    pub tools: daimyo_types::crd::HarnessTools,
    /// Maximum model turns per run.
    #[serde(default)]
    pub max_turns: Option<u32>,
    /// Session background jobs the revision enables (§11a.9). Absent when the
    /// agent's `sessions.backgroundJobs` is off: the runner then holds no job
    /// registry and the agent refuses `run_in_background`.
    #[serde(default)]
    pub background_jobs: Option<BackgroundJobs>,
    /// The served operations.
    #[serde(default)]
    pub operations: Vec<Operation>,
}

/// The compiled `sessions.backgroundJobs` block.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundJobs {
    /// Whether the agent may start session-owned jobs.
    #[serde(default)]
    pub enabled: bool,
}

/// One served operation.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Operation {
    /// Operation name.
    pub name: String,
    /// The output schema; the answer must match it when `structured`.
    #[serde(default)]
    pub output_schema: Option<Value>,
    /// Whether the operation declared an output schema (JSON answer).
    #[serde(default)]
    pub structured: bool,
    /// CEL over `input` producing the prompt.
    #[serde(default)]
    pub prompt_template: Option<String>,
}

impl HarnessDoc {
    /// Reads the document out of a revision's config bundle.
    pub fn from_bundle(bundle: &Value) -> Result<Self, String> {
        let harness = bundle
            .get("harness")
            .ok_or("the config bundle has no harness document")?;
        let kind = harness.get("kind").and_then(Value::as_str);
        if kind != Some("molecule") {
            return Err(format!(
                "the config bundle is for harness {kind:?}, not molecule"
            ));
        }
        serde_json::from_value(harness.clone())
            .map_err(|error| format!("the harness document: {error}"))
    }

    /// The operation named `name`.
    pub fn operation(&self, name: &str) -> Option<&Operation> {
        self.operations
            .iter()
            .find(|operation| operation.name == name)
    }

    /// Whether the file tools are on: molecule's `tools` action space, else
    /// bash only.
    pub fn files_enabled(&self) -> bool {
        self.tools.files.enabled()
    }

    /// Whether the revision enables session background jobs.
    pub fn jobs_enabled(&self) -> bool {
        self.background_jobs
            .as_ref()
            .is_some_and(|jobs| jobs.enabled)
    }
}

/// The prompt for one turn: the template or `input.prompt`, the files list,
/// grader feedback, and on a cold resume without saved state, the history.
///
/// `completions` are the background-job completions the engine admitted into
/// this turn. They are rendered here rather than left to the operation
/// template because the template describes a request, and a completion is
/// not one. On a job-origin turn the trigger is the completion itself, so the
/// template and `input.prompt` are skipped: `input` there is the engine's
/// delivery batch, not a user message.
pub fn render_prompt(
    operation: &Operation,
    input: &Value,
    history: &[SessionHistoryEntry],
    completions: &[JobDelivery],
    job_origin: bool,
) -> Result<String, String> {
    let empty = Map::new();
    let record = input.as_object().unwrap_or(&empty);
    let feedback = record.get("feedback");
    let mut prompt = if job_origin {
        "Background work you started in this session has finished. Its completions are below; this turn was started to deliver them, and there is no new user message.".to_string()
    } else if let Some(template) = &operation.prompt_template {
        let expr = daimyo_expr::Expr::compile(template)
            .map_err(|error| format!("promptTemplate of {}: {error}", operation.name))?;
        let scope = daimyo_expr::Scope::new().with_input(input.clone());
        match expr
            .eval(&scope, "prompt template")
            .map_err(|error| format!("promptTemplate of {}: {error}", operation.name))?
        {
            Value::String(text) => text,
            other => {
                return Err(format!(
                    "promptTemplate of {} must produce a string, got {}",
                    operation.name,
                    json_kind(&other)
                ));
            }
        }
    } else if let Some(Value::String(text)) = record.get("prompt") {
        text.clone()
    } else if feedback.is_some() {
        let mut base = record.clone();
        base.remove("feedback");
        Value::Object(base).to_string()
    } else {
        input.to_string()
    };
    let paths: Vec<&str> = record
        .get("files")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|file| match file {
            Value::String(path) => Some(path.as_str()),
            Value::Object(object) => object.get("path").and_then(Value::as_str),
            _ => None,
        })
        .collect();
    if !paths.is_empty() {
        prompt.push_str("\n\nFiles for this request (paths relative to the working directory):\n");
        prompt.push_str(
            &paths
                .iter()
                .map(|path| format!("- {path}"))
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }
    if let Some(feedback) = feedback {
        prompt.push_str(
            "\n\nGrader feedback on your previous answer (it did not meet the rubric; revise it and answer again):\n",
        );
        prompt.push_str(&feedback.to_string());
    }

    if !completions.is_empty() {
        prompt.push_str("\n\nBackground job completions admitted into this turn:\n");
        prompt.push_str(
            &completions
                .iter()
                .map(rendered_completion)
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }

    if history.is_empty() {
        return Ok(prompt);
    }
    let transcript = history
        .iter()
        .map(|entry| {
            let (who, body) = match entry.role {
                SessionRole::User => ("User", entry.input.as_ref()),
                SessionRole::Agent => ("You", entry.result.as_ref()),
            };
            format!("[turn {}] {who}: {}", entry.turn, turn_text(body))
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    let tail = if job_origin {
        format!("[background completion] {prompt}")
    } else {
        format!("[new message] User: {prompt}")
    };
    Ok(format!(
        "This conversation was restored after a restart; your earlier turns are below.\n\n{transcript}\n\n{tail}"
    ))
}

/// One admitted completion as prompt text: identity, outcome and the bounded
/// result the engine attached. The full stream stays behind `jobs output`.
fn rendered_completion(delivery: &JobDelivery) -> String {
    let job = &delivery.job;
    let mut line = format!(
        "- job {} ({} \"{}\") ended {}",
        job.native_id,
        job.kind.as_str(),
        job.label,
        match job.state {
            JobState::Succeeded => "succeeded".to_string(),
            JobState::Failed => "failed".to_string(),
            JobState::Canceled => "canceled".to_string(),
            other => format!("{other:?}").to_lowercase(),
        }
    );
    if let Some(JobMode::Service) = job.mode {
        line.push_str(", mode service");
    }
    if let Some(code) = job.exit_code {
        line.push_str(&format!(", exit code {code}"));
    }
    if let Some(summary) = &job.summary {
        line.push_str(&format!(": {summary}"));
    }
    if let Some(result) = &job.result {
        line.push_str(&format!("\n  result: {result}"));
    }
    line.push_str(&format!(
        "\n  output: call the jobs tool with action \"output\" and native job id {} (delivery {}).",
        job.native_id, delivery.id
    ));
    line
}

/// The readable text of one history entry: a prompt or result `text`, else JSON.
fn turn_text(body: Option<&Value>) -> String {
    if let Some(Value::Object(record)) = body {
        for key in ["prompt", "text"] {
            if let Some(Value::String(text)) = record.get(key) {
                return text.clone();
            }
        }
    }
    body.cloned().unwrap_or(Value::Null).to_string()
}

fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

/// The operation's result from the agent's final answer: the parsed JSON
/// object for a structured operation (the engine's schema check judges it;
/// text that is no JSON is passed on as is so that check fails with
/// `schema`), else `{"text": answer}`.
pub fn result_of(operation: &Operation, answer: &str) -> Value {
    if operation.structured {
        return serde_json::from_str(answer.trim())
            .unwrap_or_else(|_| Value::String(answer.to_owned()));
    }
    serde_json::json!({ "text": answer })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ask() -> Operation {
        Operation {
            name: "ask".to_owned(),
            output_schema: None,
            structured: false,
            prompt_template: None,
        }
    }

    #[test]
    fn prompt_lists_files_and_feedback_after_the_prompt() {
        let prompt = render_prompt(
            &ask(),
            &json!({"prompt": "fix it", "files": ["inputs/a.txt", {"path": "inputs/b"}], "feedback": {"passed": false}}),
            &[],
            &[],
            false,
        )
        .unwrap();
        assert_eq!(
            prompt,
            "fix it\n\nFiles for this request (paths relative to the working directory):\n- inputs/a.txt\n- inputs/b\n\nGrader feedback on your previous answer (it did not meet the rubric; revise it and answer again):\n{\"passed\":false}"
        );
    }

    #[test]
    fn template_must_produce_a_string() {
        let mut op = ask();
        op.prompt_template = Some("input.n".to_owned());
        let error = render_prompt(&op, &json!({"n": 1}), &[], &[], false).unwrap_err();
        assert!(error.contains("must produce a string"), "{error}");
        op.prompt_template = Some("'topic: ' + input.topic".to_owned());
        assert_eq!(
            render_prompt(&op, &json!({"topic": "wasm"}), &[], &[], false).unwrap(),
            "topic: wasm"
        );
    }

    #[test]
    fn history_is_replayed_before_the_new_message() {
        let history = vec![
            SessionHistoryEntry {
                turn: 1,
                role: SessionRole::User,
                input: Some(json!({"prompt": "hi"})),
                result: None,
                provenance: None,
            },
            SessionHistoryEntry {
                turn: 1,
                role: SessionRole::Agent,
                input: None,
                result: Some(json!({"text": "hello"})),
                provenance: None,
            },
        ];
        let prompt =
            render_prompt(&ask(), &json!({"prompt": "again"}), &history, &[], false).unwrap();
        assert!(
            prompt
                .ends_with("[turn 1] User: hi\n\n[turn 1] You: hello\n\n[new message] User: again")
        );
    }

    #[test]
    fn admitted_completion_renders_as_a_job_origin_turn() {
        let delivery: JobDelivery = serde_json::from_value(json!({
            "id": "d1",
            "job": {
                "id": "job-1",
                "session": "01JA0EXK2CHVARG90P8QW3S7D5",
                "generation": "gen-1",
                "nativeId": "native-1",
                "revision": 2,
                "kind": "command",
                "mode": null,
                "originTask": "01JA0EXK2CHVARG90P8QW3S7D6",
                "originTurn": 1,
                "parentToolCallId": "call-1",
                "parentJobId": null,
                "label": "build",
                "state": "succeeded",
                "createdAt": "2026-10-26T12:00:00Z",
                "endedAt": "2026-10-26T12:01:00Z",
                "exitCode": 0,
                "summary": "built",
                "outputCursor": 12,
                "deliveryError": null
            }
        }))
        .unwrap();
        let prompt = render_prompt(
            &ask(),
            &json!({"prompt": "ignored"}),
            &[],
            std::slice::from_ref(&delivery),
            true,
        )
        .unwrap();
        assert!(
            prompt.starts_with("Background work you started in this session has finished."),
            "{prompt}"
        );
        assert!(
            prompt.contains("Background job completions admitted into this turn:"),
            "{prompt}"
        );
        assert!(
            prompt
                .contains("- job native-1 (command \"build\") ended succeeded, exit code 0: built"),
            "{prompt}"
        );
        assert!(
            prompt.contains("native job id native-1 (delivery d1)"),
            "{prompt}"
        );
        assert!(!prompt.contains("ignored"), "{prompt}");
    }

    #[test]
    fn structured_results_parse_and_text_results_wrap() {
        let mut op = ask();
        assert_eq!(result_of(&op, "done"), json!({"text": "done"}));
        op.structured = true;
        assert_eq!(result_of(&op, " {\"ok\": true} "), json!({"ok": true}));
        assert_eq!(result_of(&op, "not json"), json!("not json"));
    }
}
