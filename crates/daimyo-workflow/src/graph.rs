//! The workflow graph interpreter (§11.1).
//!
//! A workflow run's durable state is the set of step attempts. This module
//! turns that set, plus the pinned [`WorkflowSpec`], into the next actions
//! the engine should commit: start a step, complete a parent, fail the run,
//! or wait. It never touches the database, so tests can drive it with
//! scripted step rows.

use std::collections::BTreeMap;

use daimyo_expr::{Expr, Scope};
use daimyo_store::workflow_steps::{WorkflowStepRow, WorkflowStepState};
use daimyo_types::crd::{StepKind, WorkflowSpec, WorkflowStep};
use serde_json::{Value, json};

/// Why a step attempt failed, as stored on the step row.
pub const TIMEOUT_ERROR: &str = "timeout";

pub(crate) const CALL_OUTCOME_UNKNOWN: &str = "call outcome unknown after dispatch deadline";
/// An approval expired before anyone resolved it (§11.4).
pub const EXPIRED_ERROR: &str = "expired";
/// The workflow run was cancelled while the step was running.
pub const CANCELED_ERROR: &str = "canceled";

/// What one advance of a workflow run should do next.
#[derive(Clone, Debug, PartialEq)]
pub enum Directive {
    Continue {
        path: String,
        input: Value,
        version: daimyo_types::crd::ContinuationVersion,
    },
    /// Start every step that is ready. One entry for a sequence; one per
    /// branch or map element that can start concurrently.
    Start {
        /// The steps to start, in graph order.
        steps: Vec<ReadyStep>,
    },
    /// The graph finished; `output` is the workflow result.
    Succeed {
        /// Outputs of the root steps, keyed by step id.
        output: Value,
    },
    /// A step failed after retries with no `onFailure`.
    Fail {
        /// The step path that failed.
        path: String,
        /// Why it failed.
        error: String,
    },
    /// Nothing can move until a running step completes.
    Wait,
}

/// One step an advance should start.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadyStep {
    /// Dotted path locating the step.
    pub path: String,
    /// The step definition from the pinned spec.
    pub step: WorkflowStep,
    /// Attempt number. Negative marks a condition's else branch.
    pub attempt: i32,
    pub visit: Option<Value>,
}

fn ready(path: String, step: WorkflowStep, attempt: i32) -> Directive {
    Directive::Start {
        steps: vec![ReadyStep {
            path,
            step,
            attempt,
            visit: None,
        }],
    }
}

pub fn index_steps(rows: &[WorkflowStepRow]) -> BTreeMap<String, WorkflowStepRow> {
    let mut out: BTreeMap<String, WorkflowStepRow> = BTreeMap::new();
    for row in rows {
        match out.get(&row.step_path) {
            Some(existing) if existing.attempt >= row.attempt => {}
            _ => {
                out.insert(row.step_path.clone(), row.clone());
            }
        }
    }
    out
}

/// The next thing the engine should do for a run.
///
/// `now` decides whether a failed attempt's backoff has elapsed. `input` is
/// the workflow run input, the root of every CEL scope.
pub fn next(
    run: Value,
    spec: &WorkflowSpec,
    input: &Value,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Directive, String> {
    let scope = Scope::new().with_input(input.clone()).with_run(run);
    match walk("steps", &spec.steps, scope, steps, now)? {
        Walk::Done(output) => Ok(Directive::Succeed { output }),
        Walk::Blocked(directive) => Ok(directive),
        Walk::Failed { path, error, .. } => Ok(Directive::Fail { path, error }),
    }
}

/// The CEL scope a step at `path` evaluates against.
pub fn scope_at(
    spec: &WorkflowSpec,
    input: &Value,
    steps: &BTreeMap<String, WorkflowStepRow>,
    path: &str,
) -> Result<Scope, String> {
    scope_for(spec, input, steps, path)
}

/// The CEL scope a step at `path` evaluates against.
fn scope_for(
    spec: &WorkflowSpec,
    input: &Value,
    steps: &BTreeMap<String, WorkflowStepRow>,
    path: &str,
) -> Result<Scope, String> {
    let mut scope = Scope::new().with_input(input.clone());
    if let Some(row) = steps.values().next() {
        scope.run = Some(run_metadata(&row.workflow_run_id));
    }
    let mut boundary = 0;
    let segments = segments_of(path);
    // Ancestor frames: every container step strictly above this one.
    let mut acc = String::new();
    for (index, segment) in segments.iter().enumerate() {
        if *segment == "onFailure"
            && let Some(row) = steps.get(&acc)
        {
            scope.error = Some(error_binding(
                &acc,
                row.error.as_deref().unwrap_or("failed"),
                steps,
            ));
        }
        if segment.starts_with("visit[")
            && let Some(row) = steps.get(&acc)
        {
            let v = current_visit(row)?;
            if let Some(step) = find_step(spec, &acc)
                && let StepKind::Machine(m) = &step.kind
            {
                scope = scope.with_derived(&m.derived);
                scope.add("data", v["state"]["input"].clone());
            }
            scope.state = Some(v["state"].clone());
            scope.machine = Some(v["machine"].clone());
            boundary = acc.len() + 1;
        }
        let (id, _) = split_segment(segment);
        let is_last = index + 1 == segments.len();
        if !acc.is_empty() && is_structural(segment) {
            // Structural segments (`onFailure`, `then`, …) do not name a
            // step; the frame was applied when the container was entered.
        }
        if !is_last {
            let container = if acc.is_empty() {
                id.to_owned()
            } else if is_structural(segment) {
                acc.clone()
            } else {
                format!("{acc}.{id}")
            };
            if let Some(row) = steps.get(&container) {
                apply_frame(&mut scope, row);
            }
            // Sibling outputs visible inside this container.
            if !is_structural(segment) {
                let prefix = if acc.is_empty() {
                    String::new()
                } else {
                    format!("{acc}.")
                };
                let _ = prefix;
            }
        }
        if let Some((index, item)) = segment
            .strip_prefix("map[")
            .and_then(|rest| rest.strip_suffix(']'))
            .and_then(|index| index.parse::<usize>().ok())
            .and_then(|index| {
                let item = steps
                    .get(&acc)
                    .and_then(|row| row.input.as_ref())
                    .and_then(|input| input.get("items"))
                    .and_then(|items| items.get(index))?
                    .clone();
                Some((index, item))
            })
        {
            scope.item = Some(item);
            scope.index = Some(Value::from(index as i64));
        }
        if let Some(iteration) = segment
            .strip_prefix("loop[")
            .and_then(|rest| rest.strip_suffix(']'))
            .and_then(|iteration| iteration.parse::<i64>().ok())
        {
            scope.iteration = Some(Value::from(iteration));
        }
        acc = if acc.is_empty() {
            (*segment).to_owned()
        } else {
            format!("{acc}.{segment}")
        };
    }
    let parent = parent_path(path);
    let own_id = split_segment(segments.last().copied().unwrap_or("")).0;
    // `steps` maps every completed step visible from `path`: the direct
    // siblings plus the siblings of each ancestor container, innermost
    // first so the closest definition wins on id collision. A step nested
    // in a `then`/`else` branch or an `onFailure` compensation therefore
    // sees the outputs its container's siblings produced (e.g. the §11.2
    // `file-issue` input reads `steps.review.output` from inside the
    // `file` branch).
    let mut levels = vec![(parent.clone().unwrap_or_default(), own_id.to_owned())];
    if let Some(parent) = parent.as_deref() {
        for container in ancestor_containers(parent).into_iter().rev() {
            if container == "steps" {
                continue;
            }
            if let Some(grandparent) = parent_path(&container) {
                let id = split_segment(container.rsplit('.').next().unwrap_or("")).0;
                levels.push((grandparent, id.to_owned()));
            }
        }
    }
    let mut merged = serde_json::Map::new();
    for (level, skip) in &levels {
        if level.len() < boundary {
            continue;
        }
        for (id, value) in sibling_map(level, skip, steps) {
            merged.entry(id).or_insert(value);
        }
    }
    scope = scope.with_steps(Value::Object(merged));
    if let Some(parent) = parent.as_deref() {
        // Frames of every ancestor container, outermost first, so the
        // innermost `item` wins.
        for container in ancestor_containers(parent) {
            if let Some(row) = steps.get(&container) {
                apply_frame(&mut scope, row);
            }
        }
    }
    Ok(scope)
}

/// Whether a path segment names structure rather than a step.
fn is_structural(segment: &str) -> bool {
    let base = split_segment(segment).0;
    matches!(
        base,
        "onFailure" | "then" | "else" | "map" | "loop" | "parallel" | "branches"
    )
}

/// Ancestor container step paths of `path`, outermost first.
fn ancestor_containers(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    let segments = segments_of(path);
    let mut acc = String::new();
    for segment in segments {
        acc = if acc.is_empty() {
            segment.to_owned()
        } else {
            format!("{acc}.{segment}")
        };
        if !is_structural(segment) && !segment.starts_with('[') {
            // A `[n]` suffix is part of the previous segment already.
            out.push(strip_structural_tail(&acc));
        }
    }
    out.retain(|path| !path.is_empty());
    out
}

fn strip_structural_tail(path: &str) -> String {
    let mut segments = segments_of(path);
    while segments
        .last()
        .is_some_and(|segment| is_structural(segment))
    {
        segments.pop();
    }
    segments.join(".")
}

fn segments_of(path: &str) -> Vec<&str> {
    if path.is_empty() {
        Vec::new()
    } else {
        path.split('.').collect()
    }
}

fn parent_path(path: &str) -> Option<String> {
    path.rfind('.').map(|index| path[..index].to_owned())
}

/// `id` plus an optional `[n]` or `[n][m]` suffix.
fn split_segment(segment: &str) -> (&str, &str) {
    match segment.find('[') {
        Some(index) => (&segment[..index], &segment[index..]),
        None => (segment, ""),
    }
}

fn sibling_map(
    parent: &str,
    skip_id: &str,
    steps: &BTreeMap<String, WorkflowStepRow>,
) -> serde_json::Map<String, Value> {
    let mut map = serde_json::Map::new();
    let prefix = if parent.is_empty() {
        String::new()
    } else {
        format!("{parent}.")
    };
    for (path, row) in steps {
        let Some(rest) = path.strip_prefix(&prefix) else {
            continue;
        };
        if rest.contains('.') {
            continue;
        }
        let (id, _) = split_segment(rest);
        if id == skip_id || !row.state.is_terminal() {
            continue;
        }
        map.insert(id.to_owned(), step_binding(row));
    }
    map
}

fn step_binding(row: &WorkflowStepRow) -> Value {
    json!({
        "output": row.output.clone().unwrap_or(Value::Null),
        "state": row.state.as_str(),
    })
}

fn apply_frame(scope: &mut Scope, row: &WorkflowStepRow) {
    let Some(input) = &row.input else {
        return;
    };
    if let Some(item) = input.get("item") {
        scope.item = Some(item.clone());
    }
    if let Some(index) = input.get("index").and_then(Value::as_i64) {
        scope.index = Some(Value::from(index));
    }
    if let Some(iteration) = input.get("iteration").and_then(Value::as_i64) {
        scope.iteration = Some(Value::from(iteration));
    }
}

enum Walk {
    Done(Value),
    Blocked(Directive),
    // Completed siblings belong to the list that failed, even for nested failures.
    Failed {
        path: String,
        error: String,
        outputs: Value,
    },
}

fn walk(
    prefix: &str,
    list: &[WorkflowStep],
    mut scope: Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Walk, String> {
    let mut outputs = serde_json::Map::new();
    let mut visible = scope
        .steps
        .as_ref()
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    scope = scope.with_steps(Value::Object(visible.clone()));
    for step in list {
        let path = format!("{prefix}.{}", step.id);
        match step_status(&path, step, &scope, steps, now)? {
            StepStatus::Pending { attempt } => {
                return Ok(Walk::Blocked(ready(path, step.clone(), attempt)));
            }
            StepStatus::Running => return Ok(Walk::Blocked(Directive::Wait)),
            StepStatus::Succeeded { output, frame } => {
                outputs.insert(step.id.clone(), output.clone());
                visible.insert(step.id.clone(), output);
                scope = scope.with_steps(Value::Object(visible.clone()));
                if let Some(frame) = frame {
                    apply_frame_value(&mut scope, &frame);
                }
            }
            StepStatus::Failed { error } => {
                return Ok(match &step.on_failure {
                    Some(compensation) => {
                        let failure_scope = scope
                            .clone()
                            .with_error(error_binding(&path, &error, steps));
                        let comp_prefix = format!("{path}.onFailure");
                        let comp_path = format!("{comp_prefix}.{}", compensation.id);
                        match compensation_status(
                            &comp_path,
                            compensation,
                            &failure_scope,
                            steps,
                            now,
                        )? {
                            StepStatus::Pending { attempt } => {
                                Walk::Blocked(ready(comp_path, (**compensation).clone(), attempt))
                            }
                            StepStatus::Descend(Walk::Failed { path, error, .. }) => Walk::Failed {
                                path,
                                error,
                                outputs: Value::Object(outputs),
                            },
                            StepStatus::Descend(child) => child,
                            StepStatus::Running => Walk::Blocked(Directive::Wait),
                            StepStatus::Succeeded { .. } => {
                                let failed = json!({"output": Value::Null, "state": "failed"});
                                outputs.insert(step.id.clone(), failed.clone());
                                visible.insert(step.id.clone(), failed);
                                // Later steps still see every earlier output.
                                scope = scope.with_steps(Value::Object(visible.clone()));
                                continue;
                            }
                            StepStatus::Failed { error } => Walk::Failed {
                                path: comp_path,
                                error,
                                outputs: Value::Object(outputs),
                            },
                        }
                    }
                    None => Walk::Failed {
                        path,
                        error,
                        outputs: Value::Object(outputs),
                    },
                });
            }
            StepStatus::Descend(walk) => match walk {
                Walk::Failed { path, error, .. } => {
                    return Ok(Walk::Failed {
                        path,
                        error,
                        outputs: Value::Object(outputs),
                    });
                }
                Walk::Done(output) => {
                    outputs.insert(step.id.clone(), output);
                }
                other => return Ok(other),
            },
        }
    }
    Ok(Walk::Done(Value::Object(outputs)))
}

fn apply_frame_value(scope: &mut Scope, frame: &Value) {
    if let Some(item) = frame.get("item") {
        scope.item = Some(item.clone());
    }
    if let Some(index) = frame.get("index").and_then(Value::as_i64) {
        scope.index = Some(Value::from(index));
    }
    if let Some(iteration) = frame.get("iteration").and_then(Value::as_i64) {
        scope.iteration = Some(Value::from(iteration));
    }
}

#[allow(dead_code)]
enum StepStatus {
    Pending { attempt: i32 },
    Running,
    Succeeded { output: Value, frame: Option<Value> },
    Failed { error: String },
    Descend(Walk),
}

fn compensation_status(
    path: &str,
    step: &WorkflowStep,
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    step_status(path, step, scope, steps, now)
}

fn step_status(
    path: &str,
    step: &WorkflowStep,
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    if is_container(&step.kind) {
        // A container row fails on its own only when the step times out; it
        // then behaves like any failed step instead of re-walking children.
        if let Some(row) = steps.get(path)
            && row.state == WorkflowStepState::Failed
        {
            return retry_or_fail(path, step, row, now);
        }
        if let Some(row) = steps.get(path)
            && row.state == WorkflowStepState::Succeeded
        {
            return Ok(StepStatus::Succeeded {
                output: step_binding(row),
                frame: None,
            });
        }
        return container_status(path, step, scope, steps, now);
    }
    match steps.get(path) {
        None => Ok(StepStatus::Pending { attempt: 1 }),
        Some(row) if !row.state.is_terminal() => Ok(StepStatus::Running),
        Some(row) if row.state == WorkflowStepState::Succeeded => Ok(StepStatus::Succeeded {
            output: step_binding(row),
            frame: row.input.clone(),
        }),
        Some(row) if row.state == WorkflowStepState::Skipped => Ok(StepStatus::Succeeded {
            output: step_binding(row),
            frame: None,
        }),
        Some(row) => retry_or_fail(path, step, row, now),
    }
}

fn retry_or_fail(
    path: &str,
    step: &WorkflowStep,
    row: &WorkflowStepRow,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    if let Some(ready_at) = retry_ready_at(step, row) {
        if now < ready_at {
            return Ok(StepStatus::Running);
        }
        return Ok(StepStatus::Pending {
            attempt: row.attempt + 1,
        });
    }
    Ok(StepStatus::Failed {
        error: row
            .error
            .clone()
            .unwrap_or_else(|| format!("step {path} failed")),
    })
}

/// When the attempt after the failed `row` may start, or `None` once the
/// step's attempts are used up.
fn retry_ready_at(
    step: &WorkflowStep,
    row: &WorkflowStepRow,
) -> Option<chrono::DateTime<chrono::Utc>> {
    // A lost dispatch receipt is not evidence that the request failed.
    if row.step_type == "call" && row.error.as_deref() == Some(CALL_OUTCOME_UNKNOWN) {
        return None;
    }
    let max = step
        .retry
        .as_ref()
        .map(|retry| retry.max_attempts)
        .unwrap_or(1);
    if (row.attempt as u32) >= max {
        return None;
    }
    let ended = row.ended_at.unwrap_or(row.started_at);
    Some(
        ended
            .checked_add_signed(backoff(step, row.attempt))
            .unwrap_or(ended),
    )
}

/// Backoff before the attempt that follows `failed_attempt` (W4):
/// `initial * 2^(attempt-1)`, capped at `max`.
pub fn backoff(step: &WorkflowStep, failed_attempt: i32) -> chrono::TimeDelta {
    let Some(retry) = &step.retry else {
        return chrono::TimeDelta::zero();
    };
    let seconds = retry.backoff.delay_seconds(failed_attempt.max(1) as u32);
    chrono::TimeDelta::seconds(seconds as i64)
}

fn is_container(kind: &StepKind) -> bool {
    matches!(
        kind,
        StepKind::Condition { .. }
            | StepKind::Parallel(_)
            | StepKind::Map(_)
            | StepKind::Machine(_)
            | StepKind::Loop(_)
    )
}

fn container_status(
    path: &str,
    step: &WorkflowStep,
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    match &step.kind {
        StepKind::Condition {
            condition,
            then,
            r#else,
        } => condition_status(path, step, condition, then, r#else, scope, steps, now),
        StepKind::Parallel(parallel) => {
            parallel_status(path, step, &parallel.branches, scope, steps, now)
        }
        StepKind::Map(map) => map_status(path, step, map, scope, steps, now),
        StepKind::Machine(m) => Ok(machine_status(path, step, m, scope, steps, now)
            .unwrap_or_else(|error| StepStatus::Failed { error })),
        StepKind::Loop(body) => loop_status(path, step, body, scope, steps, now),
        _ => unreachable!("container_status is only called for container kinds"),
    }
}

#[allow(clippy::too_many_arguments)]
fn condition_status(
    path: &str,
    _step: &WorkflowStep,
    condition: &str,
    then: &[WorkflowStep],
    r#else: &[WorkflowStep],
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    let taken = match steps.get(path) {
        Some(row) => row
            .input
            .as_ref()
            .and_then(|input| input.get("taken"))
            .and_then(Value::as_bool)
            .ok_or_else(|| format!("condition {path} has no recorded branch"))?,
        None => {
            // A condition that cannot be evaluated fails the step, so
            // `onFailure` or the run's failure apply instead of a stuck run.
            let flag = match Expr::compile(condition)
                .map_err(|err| err.to_string())
                .and_then(|expr| {
                    expr.eval_bool(scope, format!("{path}.condition"))
                        .map_err(|err| err.to_string())
                }) {
                Ok(flag) => flag,
                Err(error) => return Ok(StepStatus::Failed { error }),
            };
            return Ok(StepStatus::Pending {
                attempt: if flag { 1 } else { -1 },
            });
        }
    };
    let branch = if taken { then } else { r#else };
    let label = if taken { "then" } else { "else" };
    let mut branch_scope = scope.clone();
    if let Some(row) = steps.get(path) {
        apply_frame(&mut branch_scope, row);
    }
    match walk(&format!("{path}.{label}"), branch, branch_scope, steps, now)? {
        Walk::Done(output) => Ok(StepStatus::Succeeded {
            output: json!({"output": output, "state": "succeeded"}),
            frame: None,
        }),
        other => Ok(StepStatus::Descend(other)),
    }
}

/// `attempt == -1` marks a condition whose else branch was chosen, so the
/// engine records `taken: false` without a second evaluation.
pub fn condition_taken(attempt: i32) -> bool {
    attempt > 0
}

fn parallel_status(
    path: &str,
    _step: &WorkflowStep,
    branches: &[Vec<WorkflowStep>],
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    let mut outputs = Vec::new();
    let mut ready_steps = Vec::new();
    let mut waiting = false;
    for (index, branch) in branches.iter().enumerate() {
        let prefix = format!("{path}.parallel.branches[{index}]");
        match walk(&prefix, branch, scope.clone(), steps, now)? {
            Walk::Done(output) => outputs.push(output),
            Walk::Blocked(Directive::Wait) => waiting = true,
            Walk::Blocked(Directive::Start { steps }) => ready_steps.extend(steps),
            Walk::Blocked(_) => waiting = true,
            failure @ Walk::Failed { .. } => return Ok(StepStatus::Descend(failure)),
        }
    }
    if !ready_steps.is_empty() {
        return Ok(StepStatus::Descend(Walk::Blocked(Directive::Start {
            steps: ready_steps,
        })));
    }
    if waiting || outputs.len() != branches.len() {
        return Ok(StepStatus::Descend(Walk::Blocked(Directive::Wait)));
    }
    Ok(StepStatus::Succeeded {
        output: json!({"output": outputs, "state": "succeeded"}),
        frame: None,
    })
}

fn map_status(
    path: &str,
    step: &WorkflowStep,
    map: &daimyo_types::crd::MapStep,
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    let items = match steps.get(path).and_then(|row| row.input.clone()) {
        Some(input) => input
            .get("items")
            .cloned()
            .unwrap_or(Value::Array(Vec::new())),
        None => {
            return Ok(StepStatus::Pending { attempt: 1 });
        }
    };
    let items = items.as_array().cloned().unwrap_or_default();
    let mut outputs = vec![Value::Null; items.len()];
    let mut inflight = 0_u32;
    let mut ready_steps = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let prefix = format!("{path}.map[{index}]");
        let frame = json!({"item": item, "index": index});
        let mut child = scope.clone();
        apply_frame_value(&mut child, &frame);
        match walk(&prefix, &map.steps, child, steps, now)? {
            Walk::Done(output) => outputs[index] = output,
            failure @ Walk::Failed { .. } => return Ok(StepStatus::Descend(failure)),
            Walk::Blocked(Directive::Wait) => inflight += 1,
            Walk::Blocked(Directive::Start { steps }) => {
                if inflight < map.max_concurrency {
                    let room = map.max_concurrency - inflight;
                    let take = room.min(steps.len() as u32) as usize;
                    ready_steps.extend(steps.into_iter().take(take));
                    inflight += take as u32;
                }
            }
            Walk::Blocked(_) => inflight += 1,
        }
    }
    if !ready_steps.is_empty() {
        return Ok(StepStatus::Descend(Walk::Blocked(Directive::Start {
            steps: ready_steps,
        })));
    }
    if outputs.iter().any(Value::is_null) || inflight > 0 {
        return Ok(StepStatus::Descend(Walk::Blocked(Directive::Wait)));
    }
    let _ = step;
    Ok(StepStatus::Succeeded {
        output: json!({"output": outputs, "state": "succeeded"}),
        frame: None,
    })
}

fn loop_status(
    path: &str,
    _step: &WorkflowStep,
    loop_step: &daimyo_types::crd::LoopStep,
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    let mut iteration = 0_i64;
    loop {
        if iteration as u32 >= loop_step.max_iterations {
            return Ok(StepStatus::Failed {
                error: format!("loop {path} exceeded maxIterations"),
            });
        }
        let prefix = format!("{path}.loop[{iteration}]");
        let frame = json!({"iteration": iteration});
        let mut child = scope.clone();
        apply_frame_value(&mut child, &frame);
        // A loop condition sees the previous iteration's outputs as `steps`.
        child = child.with_steps(Value::Object(serde_json::Map::new()));
        // A `while` that cannot be evaluated fails the loop step, so retry,
        // `onFailure` or the run's failure apply instead of a stuck run.
        let holds = match Expr::compile(&loop_step.r#while)
            .map_err(|err| err.to_string())
            .and_then(|expr| {
                expr.eval_bool(&child, format!("{path}.loop.while"))
                    .map_err(|err| err.to_string())
            }) {
            Ok(holds) => holds,
            Err(error) => return Ok(StepStatus::Failed { error }),
        };
        if !holds {
            return Ok(StepStatus::Succeeded {
                output: json!({"output": {"iterations": iteration}, "state": "succeeded"}),
                frame: None,
            });
        }
        match walk(&prefix, &loop_step.steps, child, steps, now)? {
            Walk::Done(_) => iteration += 1,
            other => return Ok(StepStatus::Descend(other)),
        }
    }
}

/// Evaluates an `agent` step's input expression.
pub fn eval_input(source: &str, scope: &Scope, role: &str) -> Result<Value, String> {
    Expr::compile(source)
        .map_err(|err| err.to_string())?
        .eval(scope, role)
        .map_err(|err| err.to_string())
}

/// Evaluates a CEL expression that must produce a string.
pub fn eval_string(source: &str, scope: &Scope, role: &str) -> Result<String, String> {
    match eval_input(source, scope, role)? {
        Value::String(text) => Ok(text),
        other => Err(format!("{role} evaluated to {other}, expected a string")),
    }
}

/// The step type name stored on a step row (§11.1).
pub fn step_type_name(kind: &StepKind) -> &'static str {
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

/// Finds the step definition at a runtime path such as `steps.triage.map[0].review`.
pub fn find_step<'a>(spec: &'a WorkflowSpec, path: &str) -> Option<&'a WorkflowStep> {
    let mut list: &[WorkflowStep] = &spec.steps;
    let mut found: Option<&WorkflowStep> = None;
    let segments = segments_of(path);
    let mut index = 0;
    if segments.first().copied() == Some("steps") {
        index = 1;
    }
    while index < segments.len() {
        let segment = segments[index];
        if is_structural(segment) || segment.contains('[') {
            index += 1;
            continue;
        }
        let (id, _) = split_segment(segment);
        let step = list.iter().find(|step| step.id == id)?;
        found = Some(step);
        list = children_after(step, &segments[index + 1..]);
        index += 1;
    }
    found
}

fn children_after<'a>(step: &'a WorkflowStep, rest: &[&str]) -> &'a [WorkflowStep] {
    let next = rest.first().copied().unwrap_or("");
    match &step.kind {
        StepKind::Condition { then, r#else, .. } if next == "then" => then,
        StepKind::Condition {
            then: _, r#else, ..
        } if next == "else" => r#else,
        StepKind::Parallel(parallel) => {
            let index = rest
                .iter()
                .find_map(|segment| {
                    segment
                        .strip_prefix("branches[")
                        .and_then(|rest| rest.strip_suffix(']'))
                        .and_then(|index| index.parse::<usize>().ok())
                })
                .unwrap_or(0);
            parallel
                .branches
                .get(index)
                .map(Vec::as_slice)
                .unwrap_or(&[])
        }
        StepKind::Machine(m) if next.starts_with("visit[") => next
            .split_once(':')
            .and_then(|(_, name)| m.states.get(name.trim_end_matches(']')))
            .map(|state| state.enter.as_slice())
            .unwrap_or_default(),
        StepKind::Map(map) if next == "map" || next.starts_with("map[") => &map.steps,
        StepKind::Loop(body) if next == "loop" || next.starts_with("loop[") => &body.steps,
        _ if next == "onFailure" => step
            .on_failure
            .as_deref()
            .map(std::slice::from_ref)
            .unwrap_or(&[]),
        _ => &[],
    }
}

/// A running container step whose children settled.
///
/// A `map` or `condition` row stays `running` while its children run; the
/// engine records the container's own outcome once they finish.
#[derive(Clone, Debug, PartialEq)]
pub struct Settled {
    /// The container's step path.
    pub path: String,
    /// The container output, or why it failed.
    pub outcome: Result<Value, String>,
}

/// The running container rows in `steps` whose children all finished, or one
/// of which failed for good.
///
/// The engine records these before it applies [`next`], so a later step's
/// scope sees the container's output as `steps.<id>.output`: the element
/// outputs of a `map`, the chosen branch's outputs of a `condition`.
pub fn settled_containers(
    run: Value,
    spec: &WorkflowSpec,
    input: &Value,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<Settled>, String> {
    let mut settled = Vec::new();
    for (path, row) in steps {
        if row.state != WorkflowStepState::Running {
            continue;
        }
        let Some(step) = find_step(spec, path) else {
            continue;
        };
        if !is_container(&step.kind) {
            continue;
        }
        let scope = scope_for(spec, input, steps, path)?.with_run(run.clone());
        let outcome = match container_status(path, step, &scope, steps, now)? {
            StepStatus::Succeeded { output, .. } => {
                Ok(output.get("output").cloned().unwrap_or(Value::Null))
            }
            StepStatus::Failed { error } => Err(error),
            StepStatus::Descend(Walk::Failed {
                path: child, error, ..
            }) => Err(format!("{child}: {error}")),
            StepStatus::Pending { .. } | StepStatus::Descend(_) => continue,
            StepStatus::Running => continue,
        };
        settled.push(Settled {
            path: path.clone(),
            outcome,
        });
    }
    Ok(settled)
}

/// A failed attempt waiting out its retry backoff (W4).
#[derive(Clone, Debug, PartialEq)]
pub struct RetryWake {
    /// The step path.
    pub path: String,
    /// The attempt that becomes ready.
    pub attempt: i32,
    /// When it becomes ready.
    pub at: chrono::DateTime<chrono::Utc>,
}

/// Failed attempts in `steps` whose retry backoff has not elapsed at `now`.
///
/// A run that only waits out a backoff has nothing else to wake it, so the
/// engine arms a timer for each.
pub fn retry_wakeups(
    spec: &WorkflowSpec,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<RetryWake> {
    steps
        .iter()
        .filter(|(_, row)| row.state == WorkflowStepState::Failed)
        .filter_map(|(path, row)| {
            let step = find_step(spec, path)?;
            let at = retry_ready_at(step, row)?;
            (at > now).then(|| RetryWake {
                path: path.clone(),
                attempt: row.attempt + 1,
                at,
            })
        })
        .collect()
}

pub fn run_metadata(id: &str) -> Value {
    json!({"id":id,"openHandles":{"children":[],"boardItems":[],"approvals":[]}})
}

fn current_visit(row: &WorkflowStepRow) -> Result<&Value, String> {
    row.input
        .as_ref()
        .and_then(|v| v["visits"].as_array())
        .and_then(|v| v.last())
        .ok_or_else(|| format!("missing visit for {}", row.step_path))
}

fn error_binding(path: &str, message: &str, steps: &BTreeMap<String, WorkflowStepRow>) -> Value {
    let code = match message {
        "timeout"
        | "expired"
        | "canceled"
        | "max_transitions"
        | "no_matching_transition"
        | "continuation_rejected" => message,
        _ => "step_failed",
    };
    let mut error = json!({"code":code,"message":message,"path":path});
    if let Some(row) = steps.get(path)
        && row.step_type == "machine"
        && let Ok(v) = current_visit(row)
    {
        error["state"] = v["state"]["name"].clone();
        error["transitions"] = v["machine"]["transitions"].clone();
    }
    error
}

pub fn initial_visit(m: &daimyo_types::crd::MachineStep, scope: &Scope) -> Result<Value, String> {
    let name = if m.states.contains_key(&m.initial) {
        m.initial.clone()
    } else {
        eval_string(&m.initial, scope, "machine.initial")?
    };
    if !m.states.contains_key(&name) {
        return Err(format!("unknown initial state {name}"));
    }
    let input = m
        .input
        .as_ref()
        .map(|expr| eval_input(expr, scope, "machine.input"))
        .transpose()?
        .unwrap_or_else(|| scope.input.clone().unwrap_or_default());
    Ok(
        json!({"state":{"name":name,"input":input,"visit":0},"machine":{"maxTransitions":m.max_transitions,"transitions":0,"nextState":null}}),
    )
}

fn machine_status(
    path: &str,
    step: &WorkflowStep,
    m: &daimyo_types::crd::MachineStep,
    scope: &Scope,
    steps: &BTreeMap<String, WorkflowStepRow>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<StepStatus, String> {
    let Some(row) = steps.get(path) else {
        return Ok(StepStatus::Pending { attempt: 1 });
    };
    let v = current_visit(row)?;
    let name = v["state"]["name"].as_str().ok_or("missing state")?;
    let n = v["machine"]["transitions"]
        .as_u64()
        .ok_or("missing count")?;
    let state = m.states.get(name).ok_or("unknown state")?;
    let mut child = scope
        .clone()
        .with_state(v["state"].clone())
        .with_machine(v["machine"].clone())
        .with_steps(json!({}));
    child = child.with_derived(&m.derived);
    child.add("data", v["state"]["input"].clone());
    let prefix = format!("{path}.visit[{}-{n}:{name}]", row.attempt);
    let (edges, failure) = match walk(&prefix, &state.enter, child.clone(), steps, now)? {
        Walk::Done(outputs) => {
            child = child.with_steps(outputs);
            if let Some(c) = &state.r#continue {
                let input = eval_input(&c.input, &child, "continue.input")
                    .map_err(|_| "continuation_rejected".to_owned())?;
                return Ok(StepStatus::Descend(Walk::Blocked(Directive::Continue {
                    path: path.to_owned(),
                    input,
                    version: c.version,
                })));
            }
            if let Some(expr) = &state.r#return {
                let output = eval_input(expr, &child, "machine.return")?;
                return Ok(StepStatus::Succeeded {
                    output: json!({"output":output,"state":"succeeded"}),
                    frame: None,
                });
            }

            (&state.transitions, None)
        }
        Walk::Failed {
            path: failed_path,
            error,
            outputs,
        } => {
            if state.on_failure.is_empty() {
                return Err(error);
            }
            let mut binding = error_binding(&failed_path, &error, steps);
            binding["state"] = json!(name);
            binding["transitions"] = json!(n);
            child = child.with_steps(outputs).with_error(binding);
            (&state.on_failure, Some(error))
        }
        other => return Ok(StepStatus::Descend(other)),
    };
    // The edge and budget rule is the shared machine kernel's (#1).
    for t in edges {
        let mut child = child.clone();
        daimyo_machine::eval::bind(&mut child, &t.bindings)?;
        if daimyo_machine::edges::first_passing([t.when.as_deref()], &child, "transition.when")?
            .is_none()
        {
            continue;
        }
        let input = t
            .with
            .as_ref()
            .map(|expr| eval_input(expr, &child, "transition.with"))
            .transpose()?
            .unwrap_or_else(|| v["state"]["input"].clone());
        let target_state = m.states.get(&t.to).ok_or("unknown transition target")?;
        let terminal = target_state.r#return.is_some() || target_state.r#continue.is_some();
        let (target, next) = daimyo_machine::edges::budgeted(
            name,
            &t.to,
            terminal,
            n,
            m.max_transitions,
            m.on_limit.as_deref(),
        )?;
        let visit = json!({"state":{"name":target,"input":input,"visit":n+1},"machine":{"maxTransitions":m.max_transitions,"transitions":n+1,"nextState":next}});
        return Ok(StepStatus::Descend(Walk::Blocked(Directive::Start {
            steps: vec![ReadyStep {
                step: step.clone(),
                path: path.into(),
                attempt: row.attempt,
                visit: Some(visit),
            }],
        })));
    }
    Err(failure.unwrap_or_else(|| "no_matching_transition".into()))
}

#[cfg(test)]
mod machine_tests {
    use super::*;
    #[test]
    fn static_limit_and_dynamic_initial() {
        for (limit, valid) in [("a", false), ("missing", false), ("end", true)] {
            let spec:WorkflowSpec=serde_json::from_value(json!({"project":"siege","input":{"schema":{}},"steps":[{"id":"m","machine":{"initial":"input.start","onLimit":limit,"maxTransitions":1,"states":{"a":{"transitions":[{"to":"end"}]},"end":{"return":"run.id"}}}}]})).unwrap();
            assert_eq!(spec.validate().is_ok(), valid);
            let StepKind::Machine(m) = &spec.steps[0].kind else {
                panic!()
            };
            for name in ["a", "end", "unknown"] {
                let visit = initial_visit(m, &Scope::new().with_input(json!({"start":name})));
                assert_eq!(visit.is_ok(), name != "unknown");
                if let Ok(v) = visit {
                    assert_eq!(v["state"]["input"], json!({"start":name}));
                }
            }
        }
    }

    #[test]
    fn on_limit_state_never_rediverts_to_itself() {
        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {}},
            "steps": [{
                "id": "m",
                "machine": {
                    "initial": "work",
                    "maxTransitions": 1,
                    "onLimit": "limit",
                    "states": {
                        "work": {"transitions": [{"to": "work"}]},
                        "limit": {
                            "enter": [{"id": "bad", "agent": {"agent": "a", "operation": "op", "input": "{}"}}],
                            "return": "state.input",
                            "onFailure": [{"to": "work"}]
                        }
                    }
                }
            }]
        }))
        .unwrap();
        let step = &spec.steps[0];
        let StepKind::Machine(m) = &step.kind else {
            panic!()
        };
        let mut rows = BTreeMap::new();
        let now = chrono::Utc::now();
        rows.insert(
            "steps.m".into(),
            WorkflowStepRow {
                workflow_run_id: "r1".into(),
                org_id: "acme".into(),
                step_path: "steps.m".into(),
                step_id: "m".into(),
                step_type: "machine".into(),
                state: WorkflowStepState::Running,
                attempt: 1,
                input: Some(json!({"visits": [{
                    "state": {"name": "limit", "input": {}, "visit": 1},
                    "machine": {"maxTransitions": 1, "transitions": 1, "nextState": "work"}
                }]})),
                output: None,
                error: None,
                task_id: None,
                approval_id: None,
                timer_id: None,
                swarm_id: None,
                started_at: now,
                ended_at: None,
                updated_at: now,
            },
        );
        rows.insert(
            "steps.m.visit[1-1:limit].bad".into(),
            WorkflowStepRow {
                workflow_run_id: "r1".into(),
                org_id: "acme".into(),
                step_path: "steps.m.visit[1-1:limit].bad".into(),
                step_id: "bad".into(),
                step_type: "agent".into(),
                state: WorkflowStepState::Failed,
                attempt: 1,
                input: None,
                output: None,
                error: Some("boom".into()),
                task_id: None,
                approval_id: None,
                timer_id: None,
                swarm_id: None,
                started_at: now,
                ended_at: Some(now),
                updated_at: now,
            },
        );
        let status = machine_status("steps.m", step, m, &Scope::new(), &rows, now);
        assert!(matches!(status, Err(ref e) if e == "max_transitions"));
    }
}
