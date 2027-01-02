//! The rendered harness document a molecule revision carries (§6.3), and the
//! prompt a turn's input becomes.
//!
//! The document is the revision's config bundle: `{"harness": {kind, model,
//! systemPrompt?, skills?, tools, maxTurns?, operations}}`. The prompt rules
//! are the TypeScript harness runner's (`sdk/typescript/.../harness/prompt.ts`),
//! so a task reads the same to a molecule agent as to a CLI harness.

use std::collections::BTreeMap;

use daimyo_types::contract::{InterruptedToolCall, SessionHistoryEntry, SessionRole, TaskResume};
use daimyo_types::jobs::{JobDelivery, JobKind, JobMode, JobState};
use serde::Deserialize;
use serde_json::{Map, Value};

/// The harness document of one revision.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessDoc {
    /// The model alias the model grant allows.
    pub model: String,
    /// Resolved secondary models from the grant-checked revision.
    #[serde(default)]
    pub models: daimyo_types::crd::HarnessModelSlots,
    /// The model grant authorizing the decision alias, resolved by the compiler.
    #[serde(default)]
    pub decision_grant: Option<String>,
    /// Fallbacks indexed by role, independent even when model names coincide.
    #[serde(default)]
    pub role_fallbacks: BTreeMap<String, Vec<String>>,
    /// Primary backups. Old bundles can obtain these from the issued grant.
    #[serde(default)]
    pub fallback_models: Vec<String>,
    /// Names of the grants authorizing aliases when multiple keys exist.
    #[serde(default)]
    pub model_grants: BTreeMap<String, String>,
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
    /// Agent-level default skill names when operations introduce extra
    /// operation-scoped skills into `skills`.
    #[serde(default)]
    pub default_skills: Option<Vec<String>>,
    /// The built-in tool groups.
    #[serde(default)]
    pub tools: daimyo_types::crd::HarnessTools,
    /// Non-optional MCP grant names derived by the revision compiler.
    #[serde(default)]
    pub required_mcp_servers: Vec<String>,
    /// MCP grant names whose tools are looked up on demand (`mcp.onDemand`).
    #[serde(default)]
    pub on_demand_mcp_servers: Vec<String>,
    /// Maximum model turns per run.
    #[serde(default)]
    pub max_turns: Option<u32>,
    /// Optional limits and recovery policy, otherwise Molecule defaults apply.
    #[serde(default)]
    pub child_max_turns: Option<u32>,
    /// Optional number of schema repair attempts.
    #[serde(default)]
    pub answer_repair_attempts: Option<u32>,
    /// Optional repeated identical failure termination threshold.
    #[serde(default)]
    pub max_identical_failures: Option<u32>,
    /// Optional sampling temperature forwarded to the model provider.
    #[serde(default)]
    pub temperature: Option<f64>,
    /// Optional reasoning effort forwarded to molecule's `AgentConfig`.
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    /// Whether the built-in `update_plan` tool is exposed; defaults to `true`
    /// when omitted.
    #[serde(default)]
    pub plan: Option<bool>,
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
    /// Static per-operation harness overrides.
    #[serde(default)]
    pub harness: Option<daimyo_types::crd::OperationHarnessOverride>,
}

/// Resolved effective harness settings for one turn under the precedence
/// cascade `agent.harness <- operation.harness <- task.{model, reasoningEffort}`.
#[derive(Clone, Debug, PartialEq)]
pub struct EffectiveHarness {
    /// Effective model alias.
    pub model: String,
    /// Effective reasoning effort, when set.
    pub reasoning_effort: Option<String>,
    /// Effective sampling temperature, when set.
    pub temperature: Option<f64>,
    /// Effective max model turns, when set.
    pub max_turns: Option<u32>,
    /// Maximum turns per child agent.
    pub child_max_turns: Option<u32>,
    /// Maximum answer schema repair attempts.
    pub answer_repair_attempts: Option<u32>,
    /// Repeated identical failure threshold.
    pub max_identical_failures: Option<u32>,
    /// Effective skills map (`skill -> (relative path -> text)`).
    pub skills: BTreeMap<String, BTreeMap<String, String>>,
    /// Whether the effective skills differ from the run's full `doc.skills`
    /// directory (requiring a narrowed per-operation skills directory).
    pub narrowed_skills: bool,
    /// Optional operation-specific instructions appended after the agent-level
    /// `systemPrompt`.
    pub system_prompt: Option<String>,
}

impl HarnessDoc {
    /// Only omitted roles inherit the effective primary, including its backups.
    pub(crate) fn secondary_chain<'a>(
        &'a self,
        role: &str,
        route: Option<&'a daimyo_types::crd::ModelRoute>,
        primary: &'a str,
        backups: &'a [String],
    ) -> (&'a str, &'a [String]) {
        match route {
            None => (primary, backups),
            Some(route) => (
                route.model(),
                self.role_fallbacks
                    .get(role)
                    .map(Vec::as_slice)
                    .unwrap_or_else(|| route.fallbacks()),
            ),
        }
    }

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

    /// Resolves effective settings for `operation` + `task` using the cascade
    /// `agent.harness <- operation.harness <- task.{model, reasoningEffort}`.
    pub fn effective(
        &self,
        operation: &Operation,
        task: &daimyo_types::contract::TaskContext,
    ) -> EffectiveHarness {
        let ov = operation.harness.as_ref();
        let model = task
            .model
            .clone()
            .or_else(|| ov.and_then(|o| o.model.clone()))
            .unwrap_or_else(|| self.model.clone());
        let reasoning_effort = task
            .reasoning_effort
            .clone()
            .or_else(|| ov.and_then(|o| o.reasoning_effort.clone()))
            .or_else(|| self.reasoning_effort.clone());
        let temperature = ov.and_then(|o| o.temperature).or(self.temperature);
        let max_turns = ov.and_then(|o| o.max_turns).or(self.max_turns);
        let child_max_turns = ov.and_then(|o| o.child_max_turns).or(self.child_max_turns);
        let answer_repair_attempts = ov
            .and_then(|o| o.answer_repair_attempts)
            .or(self.answer_repair_attempts);
        let max_identical_failures = ov
            .and_then(|o| o.max_identical_failures)
            .or(self.max_identical_failures);
        let selected_names = ov
            .and_then(|o| o.skills.as_deref())
            .or(self.default_skills.as_deref());
        let (skills, narrowed_skills) = match selected_names {
            Some(names) => {
                let filtered: BTreeMap<String, BTreeMap<String, String>> = names
                    .iter()
                    .filter_map(|name| self.skills.get(name).map(|f| (name.clone(), f.clone())))
                    .collect();
                (filtered, true)
            }
            None => (self.skills.clone(), false),
        };
        let system_prompt = ov
            .and_then(|o| o.system_prompt.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        EffectiveHarness {
            model,
            reasoning_effort,
            temperature,
            max_turns,
            child_max_turns,
            answer_repair_attempts,
            max_identical_failures,
            skills,
            narrowed_skills,
            system_prompt,
        }
    }

    /// Whether the file tools are on: molecule's `tools` action space, else
    /// bash only.
    pub fn files_enabled(&self) -> bool {
        self.tools.files.enabled()
    }

    /// Whether the built-in `update_plan` tool is enabled (defaults to `true`).
    pub fn plan_enabled(&self) -> bool {
        self.plan.unwrap_or(true)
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
        prompt.push_str("\n\n");
        prompt.push_str(&render_completions_notice(completions));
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

/// The prompt notice for tool calls a pod loss interrupted (§8.7).
///
/// Mirrors the TypeScript harness runner's `interruptedNotice`: every call left
/// open in the journal is named in order, warning that none was repeated
/// automatically and that each may already have taken effect.
pub fn interrupted_notice(interrupted: &[InterruptedToolCall]) -> String {
    let single = interrupted.len() == 1;
    let mut lines = Vec::with_capacity(interrupted.len() + 3);
    let header = if single {
        "[daimyo] The previous instance of this task was lost while a tool call was in flight."
            .to_owned()
    } else {
        format!(
            "[daimyo] The previous instance of this task was lost while {} tool calls were in flight.",
            interrupted.len()
        )
    };
    lines.push(format!(
        "{header} {} NOT repeated automatically, and {} already have taken effect:",
        if single {
            "The call was"
        } else {
            "The calls were"
        },
        if single { "it may" } else { "each may" },
    ));
    for (index, call) in interrupted.iter().enumerate() {
        let output = match &call.output {
            None | Some(Value::Null) => "none".to_owned(),
            Some(other) => other.to_string(),
        };
        let label = if single {
            String::new()
        } else {
            format!("{}. ", index + 1)
        };
        lines.push(format!(
            "{label}the tool call {:?} with arguments {} (output journaled before the loss: {output})",
            call.name, call.args
        ));
    }
    lines.push(format!(
        "Do not blindly re-run {}: verify {} first",
        if single { "it" } else { "them" },
        if single {
            "its effect"
        } else {
            "each one's effect"
        },
    ));
    lines.push(
        "(read the target, check the side effect), then continue the task from where it stopped."
            .to_owned(),
    );
    lines.join("\n")
}

/// Renders the user input for a durably resumed task or session turn (§8.7).
///
/// When `from_mid_turn_checkpoint` is `true`, `molecule-agent`'s `run_resumed`
/// already restores the checkpointed conversation (which includes this turn's
/// original prompt and all completed tool calls/results up to the checkpoint)
/// and appends this input as the next user message — so we send a concise
/// continuation/interrupted-tool notice instead of duplicating the original
/// prompt. When `from_mid_turn_checkpoint` is `false` (the previous instance
/// was lost before saving a checkpoint for this turn), we render the full turn
/// prompt and prepend the interrupted-call / restart notice.
pub fn render_resume_prompt(
    operation: &Operation,
    input: &Value,
    history: &[SessionHistoryEntry],
    completions: &[JobDelivery],
    job_origin: bool,
    resume: &TaskResume,
    from_mid_turn_checkpoint: bool,
) -> Result<String, String> {
    if from_mid_turn_checkpoint {
        let mut prompt = if resume.interrupted.is_empty() {
            "[daimyo] The previous instance of this task was lost and restored from your last checkpoint. Your workspace files and prior conversation are intact. Continue from where it stopped without repeating already completed work.".to_owned()
        } else {
            interrupted_notice(&resume.interrupted)
        };
        if !completions.is_empty() {
            prompt.push_str("\n\n");
            prompt.push_str(&render_completions_notice(completions));
        }
        return Ok(prompt);
    }

    let base = render_prompt(operation, input, history, completions, job_origin)?;
    let prefix = if resume.interrupted.is_empty() {
        "[daimyo] The previous instance of this task was lost before a mid-turn checkpoint was saved. Inspect the workspace (/work) for any partial progress before continuing.".to_owned()
    } else {
        interrupted_notice(&resume.interrupted)
    };
    Ok(format!("{prefix}\n\n{base}"))
}

/// Bytes of one job's retained output tail carried inline in a completion notice.
const JOB_NOTICE_TAIL_LIMIT: usize = 4 * 1024;
/// Bytes of one job's result carried inline in a completion notice.
const JOB_NOTICE_RESULT_LIMIT: usize = 4 * 1024;
/// Total byte budget across all completions in one admitted turn.
const JOB_NOTICE_TOTAL_LIMIT: usize = 64 * 1024;

fn truncate_utf8_prefix(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    if max_bytes < 3 {
        return String::new();
    }
    let mut end = max_bytes - 3;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

fn truncate_utf8_tail(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut start = text.len() - max_bytes;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_owned()
}

fn render_completions_notice(completions: &[JobDelivery]) -> String {
    let header =
        "Background job completions admitted into this turn (do not repeat completed work):\n";
    let count = completions.len().max(1);
    let share = JOB_NOTICE_TOTAL_LIMIT
        .saturating_sub(header.len())
        .saturating_sub(count.saturating_sub(1))
        / count;
    let body = completions
        .iter()
        .map(|delivery| rendered_completion(delivery, share.max(512)))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{header}{body}")
}

/// One admitted completion as bounded prompt text: identity, outcome, summary,
/// bounded inline result (4 KiB), retained output tail (4 KiB), command/cwd,
/// and delivery errors. Engine-owned `agent_call` jobs carry their result inline
/// without pointing at the native `jobs output` tool.
fn rendered_completion(delivery: &JobDelivery, budget: usize) -> String {
    let job = &delivery.job;
    if matches!(
        job.kind,
        JobKind::SwarmMessage | JobKind::SwarmItem | JobKind::SessionAlarm
    ) {
        if let Some(xml) = job
            .result
            .as_ref()
            .and_then(|v| v.get("xml"))
            .and_then(Value::as_str)
        {
            return truncate_utf8_prefix(xml, budget.max(512));
        }
        if let Some(summary) = &job.summary {
            return truncate_utf8_prefix(summary, budget.max(512));
        }
    }
    let mut line = format!(
        "- job {} ({} \"{}\") ended {}",
        job.native_id,
        job.kind.as_str(),
        truncate_utf8_prefix(&job.label, 128),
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
        line.push_str(&format!(": {}", truncate_utf8_prefix(summary, 512)));
    }
    let mut remaining = budget.saturating_sub(line.len());
    if let Some(result) = &job.result {
        let raw = match result {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let cap = JOB_NOTICE_RESULT_LIMIT.min(remaining.saturating_sub(12));
        if cap > 0 {
            let chunk = format!("\n  result: {}", truncate_utf8_prefix(&raw, cap));
            remaining = remaining.saturating_sub(chunk.len());
            line.push_str(&chunk);
        }
    }
    if let Some(snapshot) = &job.output_snapshot
        && !snapshot.text.is_empty()
    {
        let cap = JOB_NOTICE_TAIL_LIMIT.min(remaining.saturating_sub(17));
        if cap > 0 {
            let chunk = format!(
                "\n  output tail: {}",
                truncate_utf8_tail(&snapshot.text, cap)
            );
            remaining = remaining.saturating_sub(chunk.len());
            line.push_str(&chunk);
        }
    }
    if let Some(cmd) = &job.command {
        let cap = 256.min(remaining.saturating_sub(14));
        if cap > 0 {
            let chunk = format!("\n  command: {}", truncate_utf8_prefix(cmd, cap));
            remaining = remaining.saturating_sub(chunk.len());
            line.push_str(&chunk);
        }
    }
    if let Some(cwd) = &job.cwd {
        let cap = 256.min(remaining.saturating_sub(10));
        if cap > 0 {
            let chunk = format!("\n  cwd: {}", truncate_utf8_prefix(cwd, cap));
            remaining = remaining.saturating_sub(chunk.len());
            line.push_str(&chunk);
        }
    }
    if let Some(err) = &job.delivery_error {
        let cap = 256.min(remaining.saturating_sub(14));
        if cap > 0 {
            let chunk = format!("\n  delivery: {}", truncate_utf8_prefix(err, cap));
            line.push_str(&chunk);
        }
    }
    if job.kind.is_native() {
        line.push_str(&format!(
            "\n  output: call the jobs tool with action \"output\" and native job id {} (delivery {}).",
            job.native_id, delivery.id
        ));
    }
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

/// Extracts a JSON value from a structured answer using the exact same rules
/// as `molecule::react::extract_answer_json`:
/// 1. Direct JSON parse of the trimmed answer.
/// 2. A single unambiguous fenced code block (```` ```json ```` / ```` ``` ```` / `~~~`),
///    preferring `json`-tagged fences when present.
/// 3. A single unambiguous outermost JSON object (`{...}`) or array (`[...]`)
///    embedded in prose.
///
/// Keeping host settlement aligned with Molecule's in-loop schema validator
/// ensures any answer `molecule::react::check_answer` accepted (such as a
/// markdown-fenced JSON object or JSON followed by a brief note) settles as a
/// parsed JSON `Value` instead of falling back to `Value::String`.
pub fn extract_answer_json(answer: &str) -> Result<Value, String> {
    let trimmed = answer.trim();
    let direct_err = match serde_json::from_str::<Value>(trimmed) {
        Ok(value) => return Ok(value),
        Err(err) => err,
    };

    // 1. Scan fenced code blocks embedded in prose.
    let mut json_tagged: Vec<Value> = Vec::new();
    let mut untagged: Vec<Value> = Vec::new();
    let lines: Vec<&str> = trimmed.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i].trim_start();
        let fence = if line.starts_with("```") {
            Some("```")
        } else if line.starts_with("~~~") {
            Some("~~~")
        } else {
            None
        };
        if let Some(marker) = fence {
            let info = line[marker.len()..].trim();
            let is_json_tag = info.eq_ignore_ascii_case("json");
            let mut body_lines = Vec::new();
            let mut j = i + 1;
            let mut closed = false;
            while j < lines.len() {
                if lines[j].trim_start().starts_with(marker)
                    && lines[j].trim_start()[marker.len()..].trim().is_empty()
                {
                    closed = true;
                    break;
                }
                body_lines.push(lines[j]);
                j += 1;
            }
            if closed {
                let candidate = body_lines.join("\n");
                if let Ok(val) = serde_json::from_str::<Value>(candidate.trim()) {
                    if is_json_tag {
                        json_tagged.push(val);
                    } else {
                        untagged.push(val);
                    }
                }
                i = j + 1;
                continue;
            }
        }
        i += 1;
    }
    if json_tagged.len() == 1 {
        return Ok(json_tagged.pop().unwrap());
    }
    if json_tagged.len() > 1 {
        return Err("answer contains multiple JSON fenced blocks".to_owned());
    }
    if untagged.len() == 1 {
        return Ok(untagged.pop().unwrap());
    }
    if untagged.len() > 1 {
        return Err("answer contains multiple JSON fenced blocks".to_owned());
    }

    // 2. Scan for a single unambiguous outermost JSON object or array in prose.
    let mut candidates: Vec<Value> = Vec::new();
    let mut offset = 0;
    while offset < trimmed.len() {
        let ch = trimmed[offset..].chars().next().unwrap();
        if ch == '{' || ch == '[' {
            let mut de =
                serde_json::Deserializer::from_str(&trimmed[offset..]).into_iter::<Value>();
            if let Some(Ok(val)) = de.next()
                && matches!(val, Value::Object(_) | Value::Array(_))
            {
                let consumed = de.byte_offset().max(ch.len_utf8());
                candidates.push(val);
                offset += consumed;
                continue;
            }
        }
        offset += ch.len_utf8();
    }
    if candidates.len() == 1 {
        return Ok(candidates.pop().unwrap());
    }
    if candidates.len() > 1 {
        return Err("answer contains multiple JSON objects/arrays".to_owned());
    }

    Err(format!("answer is not JSON: {direct_err}"))
}

/// The operation's result from the agent's final answer: the parsed JSON
/// value for a structured operation (the engine's schema check judges it;
/// text that yields no unambiguous JSON is passed on as is so that check fails
/// with `schema`), else `{"text": answer}`.
pub fn result_of(operation: &Operation, answer: &str) -> Value {
    if operation.structured {
        return extract_answer_json(answer).unwrap_or_else(|_| Value::String(answer.to_owned()));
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
            harness: None,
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
            prompt.contains("Background job completions admitted into this turn"),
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

    #[test]
    fn agent_call_completion_renders_inline_without_native_jobs_hint_and_caps_size() {
        let big_result = "R".repeat(8192);
        let big_tail = format!("{}TAIL_END", "T".repeat(8192));
        let delivery: JobDelivery = serde_json::from_value(json!({
            "id": "d-agent-1",
            "job": {
                "id": "session:engine:child-1",
                "session": "01JA0EXK2CHVARG90P8QW3S7D5",
                "generation": "engine",
                "nativeId": "child-1",
                "revision": 1,
                "kind": "agent_call",
                "mode": null,
                "originTask": "01JA0EXK2CHVARG90P8QW3S7D6",
                "originTurn": 1,
                "parentToolCallId": "call-1",
                "parentJobId": null,
                "label": "trip-planner.ask",
                "state": "succeeded",
                "createdAt": "2026-10-26T12:00:00Z",
                "endedAt": "2026-10-26T12:01:00Z",
                "summary": "Found flights",
                "result": { "text": big_result },
                "outputSnapshot": { "baseCursor": 0, "text": big_tail, "eof": true },
                "deliveryError": null
            }
        }))
        .unwrap();
        let prompt = render_prompt(&ask(), &json!({}), &[], &[delivery], true).unwrap();
        assert!(prompt.contains("agent_call"), "{prompt}");
        assert!(prompt.contains("Found flights"), "{prompt}");
        assert!(prompt.contains("TAIL_END"), "{prompt}");
        assert!(
            !prompt.contains("call the jobs tool with action \"output\""),
            "engine-owned agent_call should not reference native jobs output tool"
        );
        assert!(prompt.len() < JOB_NOTICE_TOTAL_LIMIT + 512);
    }

    #[test]
    fn interrupted_notice_names_single_and_multiple_calls() {
        let single = interrupted_notice(&[InterruptedToolCall {
            id: "c1".to_owned(),
            name: "mcp__github__create_issue".to_owned(),
            args: json!({"title": "bug"}),
            server: Some("github".to_owned()),
            output: None,
        }]);
        assert!(
            single.contains("while a tool call was in flight"),
            "{single}"
        );
        assert!(
            single.contains("The call was NOT repeated automatically"),
            "{single}"
        );
        assert!(single.contains("\"mcp__github__create_issue\""), "{single}");
        assert!(
            single.contains("output journaled before the loss: none"),
            "{single}"
        );

        let multi = interrupted_notice(&[
            InterruptedToolCall {
                id: "c1".to_owned(),
                name: "bash".to_owned(),
                args: json!({"command": "make deploy"}),
                server: None,
                output: Some(json!("building...")),
            },
            InterruptedToolCall {
                id: "c2".to_owned(),
                name: "mcp__slack__post".to_owned(),
                args: json!({"channel": "#ops"}),
                server: Some("slack".to_owned()),
                output: None,
            },
        ]);
        assert!(
            multi.contains("while 2 tool calls were in flight"),
            "{multi}"
        );
        assert!(multi.contains("1. the tool call \"bash\""), "{multi}");
        assert!(
            multi.contains("output journaled before the loss: \"building...\""),
            "{multi}"
        );
        assert!(
            multi.contains("2. the tool call \"mcp__slack__post\""),
            "{multi}"
        );
    }

    #[test]
    fn resume_prompt_avoids_duplicating_original_prompt_when_checkpointed() {
        let resume = TaskResume {
            last_event: 12,
            interrupted: vec![InterruptedToolCall {
                id: "c1".to_owned(),
                name: "mcp__gh__comment".to_owned(),
                args: json!({"body": "hi"}),
                server: Some("gh".to_owned()),
                output: None,
            }],
            journal: "tasks/p/a/2026/11/t/journal/".to_owned(),
        };
        let from_ckpt = render_resume_prompt(
            &ask(),
            &json!({"prompt": "original user instructions"}),
            &[],
            &[],
            false,
            &resume,
            true,
        )
        .unwrap();
        assert!(from_ckpt.contains("mcp__gh__comment"), "{from_ckpt}");
        assert!(
            !from_ckpt.contains("original user instructions"),
            "checkpoint already contains the original prompt: {from_ckpt}"
        );

        let clean_resume = TaskResume {
            last_event: 12,
            interrupted: Vec::new(),
            journal: "tasks/p/a/2026/11/t/journal/".to_owned(),
        };
        let clean_ckpt = render_resume_prompt(
            &ask(),
            &json!({"prompt": "original user instructions"}),
            &[],
            &[],
            false,
            &clean_resume,
            true,
        )
        .unwrap();
        assert!(
            clean_ckpt.contains("restored from your last checkpoint"),
            "{clean_ckpt}"
        );
        assert!(
            !clean_ckpt.contains("original user instructions"),
            "{clean_ckpt}"
        );

        let no_ckpt = render_resume_prompt(
            &ask(),
            &json!({"prompt": "original user instructions"}),
            &[],
            &[],
            false,
            &resume,
            false,
        )
        .unwrap();
        assert!(no_ckpt.contains("mcp__gh__comment"), "{no_ckpt}");
        assert!(no_ckpt.ends_with("original user instructions"), "{no_ckpt}");
    }

    #[test]
    fn from_bundle_parses_optional_temperature_and_reasoning_effort() {
        let with_dials = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "moira/strong",
                "temperature": 0.2,
                "reasoningEffort": "high",
                "tools": {"bash": true, "files": true, "web": false},
                "operations": []
            }
        }))
        .unwrap();
        assert_eq!(with_dials.temperature, Some(0.2));
        assert_eq!(with_dials.reasoning_effort.as_deref(), Some("high"));

        let without_dials = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "moira/strong",
                "tools": {"bash": true, "files": false, "web": false},
                "operations": []
            }
        }))
        .unwrap();
        assert_eq!(without_dials.temperature, None);
        assert_eq!(without_dials.child_max_turns, None);
        assert_eq!(without_dials.answer_repair_attempts, None);
        assert_eq!(without_dials.max_identical_failures, None);
        assert_eq!(without_dials.reasoning_effort, None);
        assert_eq!(without_dials.plan, None);
        assert!(without_dials.plan_enabled());

        let with_plan_false = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "moira/strong",
                "plan": false,
                "tools": {"bash": false, "files": false, "web": false},
                "operations": []
            }
        }))
        .unwrap();
        assert_eq!(with_plan_false.plan, Some(false));
        assert!(!with_plan_false.plan_enabled());

        let with_plan_true = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "moira/strong",
                "plan": true,
                "tools": {"bash": false, "files": false, "web": false},
                "operations": []
            }
        }))
        .unwrap();
        assert_eq!(with_plan_true.plan, Some(true));
        assert!(with_plan_true.plan_enabled());
    }

    #[test]
    fn effective_cascades_agent_operation_and_task_overrides_and_narrows_skills() {
        let doc = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "moira/strong",
                "temperature": 0.4,
                "reasoningEffort": "medium",
                "maxTurns": 20,
                "childMaxTurns": 9,
                "answerRepairAttempts": 2,
                "maxIdenticalFailures": 3,
                "tools": {"bash": false, "files": false, "web": false},
                "skills": {
                    "base": {"SKILL.md": "# base"},
                    "deep": {"SKILL.md": "# deep"}
                },
                "defaultSkills": ["base"],
                "operations": [
                    { "name": "plain" },
                    {
                        "name": "deep",
                        "harness": {
                            "model": "moira/frontier",
                            "reasoningEffort": "high",
                            "temperature": 0.1,
                            "maxTurns": 8,
                            "childMaxTurns": 4,
                            "answerRepairAttempts": 5,
                            "maxIdenticalFailures": 6,
                            "skills": ["deep"]
                        }
                    }
                ]
            }
        }))
        .unwrap();

        let task_plain = daimyo_types::contract::TaskContext {
            id: daimyo_types::ids::TaskId::generate(),
            org: daimyo_types::ids::OrgName::new("seven30").unwrap(),
            project: daimyo_types::ids::ProjectName::new("foundry").unwrap(),
            agent: daimyo_types::ids::AgentName::new("forecaster").unwrap(),
            revision: daimyo_types::ids::RevisionId::from_number(1).unwrap(),
            config_version: 1,
            deadline: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
            trigger: daimyo_types::task::TriggerInfo::new(
                daimyo_types::task::TriggerKind::Api,
                "user:test",
            ),
            session: None,
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: std::collections::BTreeMap::new(),
        };

        let eff_plain = doc.effective(&doc.operations[0], &task_plain);
        assert_eq!(eff_plain.model, "moira/strong");
        assert_eq!(eff_plain.reasoning_effort.as_deref(), Some("medium"));
        assert_eq!(eff_plain.temperature, Some(0.4));
        assert_eq!(eff_plain.max_turns, Some(20));
        assert_eq!(eff_plain.child_max_turns, Some(9));
        assert_eq!(eff_plain.answer_repair_attempts, Some(2));
        assert_eq!(eff_plain.max_identical_failures, Some(3));
        assert_eq!(
            eff_plain.skills.keys().cloned().collect::<Vec<_>>(),
            vec!["base".to_owned()]
        );

        let eff_deep = doc.effective(&doc.operations[1], &task_plain);
        assert_eq!(eff_deep.model, "moira/frontier");
        assert_eq!(eff_deep.reasoning_effort.as_deref(), Some("high"));
        assert_eq!(eff_deep.temperature, Some(0.1));
        assert_eq!(eff_deep.max_turns, Some(8));
        assert_eq!(eff_deep.child_max_turns, Some(4));
        assert_eq!(eff_deep.answer_repair_attempts, Some(5));
        assert_eq!(eff_deep.max_identical_failures, Some(6));
        assert_eq!(
            eff_deep.skills.keys().cloned().collect::<Vec<_>>(),
            vec!["deep".to_owned()]
        );

        let mut task_override = task_plain;
        task_override.model = Some("moira/balanced".to_owned());
        task_override.reasoning_effort = Some("low".to_owned());
        let eff_task = doc.effective(&doc.operations[1], &task_override);
        assert_eq!(eff_task.model, "moira/balanced");
        assert_eq!(eff_task.reasoning_effort.as_deref(), Some("low"));
        assert_eq!(eff_task.temperature, Some(0.1));
        assert_eq!(eff_task.max_turns, Some(8));
    }

    #[test]
    fn result_of_extracts_fenced_and_prose_wrapped_structured_json() {
        let structured = Operation {
            name: "run".to_owned(),
            output_schema: Some(json!({"type": "object", "required": ["cards"]})),
            structured: true,
            prompt_template: None,
            harness: None,
        };

        // 1. Direct JSON passes straight through.
        assert_eq!(
            result_of(&structured, r#"{"cards": []}"#),
            json!({"cards": []})
        );

        // 2. Markdown ```json fence with nested escaped ```orion-table inside body string
        // (regression from orion-feed-markets 01M9E9ZPZPV7Q47E5H6WQD9KB6).
        let fenced = "```json\n{\"cards\": [{\"key\": \"markets:today\", \"body\": \"Close.\\n```orion-table\\n{\\\"columns\\\": [\\\"name\\\"]}\\n```\"}]}\n```";
        assert_eq!(
            result_of(&structured, fenced),
            json!({"cards": [{"key": "markets:today", "body": "Close.\n```orion-table\n{\"columns\": [\"name\"]}\n```"}]})
        );

        // 3. Prose before/after a single unambiguous JSON object
        // (regression from orion-feed-sports 01M9FAADB4R739777SVGVHGF4S).
        let trailing_prose = "{\"cards\": []}\n\nThe ESPN scoreboard data is unavailable.";
        assert_eq!(result_of(&structured, trailing_prose), json!({"cards": []}));

        let fenced_in_prose = "Summary:\n~~~json\n{\"cards\": [{\"key\": \"k\"}]}\n~~~\nDone.";
        assert_eq!(
            result_of(&structured, fenced_in_prose),
            json!({"cards": [{"key": "k"}]})
        );

        // 4. Ambiguous multiple JSON objects stay raw string so schema validation rejects them.
        let ambiguous = r#"{"cards": []} and {"cards": [1]}"#;
        assert_eq!(
            result_of(&structured, ambiguous),
            Value::String(ambiguous.to_owned())
        );

        // 5. Unstructured operation always wraps in {"text": ...}.
        let plain = ask();
        assert_eq!(result_of(&plain, fenced), json!({"text": fenced}));
    }
}
