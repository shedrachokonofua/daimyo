//! Explains whether an event or signal would wake a run's waits (roadmap #10a).
//!
//! A diagnostic answers "why didn't event X wake waiter Y?" without advancing
//! the run. Two kinds of waiter exist today:
//!
//! - `waitEvent` steps (graph and script), matched by NATS subject and a CEL
//!   filter over the CloudEvent. These are evaluated purely: the explanation
//!   lists each check the trigger consumer applies, in its order.
//! - `await` / `board.await` steps with `signal` sources. Selection depends on
//!   the whole pending inbox (oldest wins, `latest` ordering, cutoffs and
//!   earlier sources), so the outcome is computed by running the engine's own
//!   [`crate::wait::check`] inside a savepoint that is always rolled back. The
//!   per-source checks beside it say why.
//!
//! Nothing here commits: the caller's transaction is rolled back.

use chrono::{DateTime, Utc};
use daimyo_expr::Scope;
use daimyo_store::event_waits::EventWaitRow;
use daimyo_store::workflow_runs::{self, WorkflowRunRow};
use daimyo_store::workflow_steps::{self, WorkflowStepRow, WorkflowStepState};
use daimyo_types::crd::{StepKind, WorkflowSpec};
use daimyo_types::problem::Problem;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection};

use crate::engine::StartError;
use crate::error::{into_problem, invalid_input, not_found};
use crate::graph;

/// What to explain against a run's waits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum ExplainProbe {
    /// A CloudEvent as the trigger consumer would see it on `subject`.
    Event {
        /// The NATS subject the event arrives on.
        subject: String,
        /// The CloudEvent, as JSON.
        event: Value,
    },
    /// A signal that has not been sent: would it wake a wait if it were?
    Signal {
        /// Signal name.
        name: String,
        /// Signal input.
        #[serde(default)]
        input: Value,
    },
    /// A signal already in the run's inbox, by id.
    SignalId {
        /// The signal id from its receipt.
        id: String,
    },
}

/// The outcome for one waiter (or one source of an `await`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The probe would complete this wait.
    Wakes,
    /// A check failed; the probe stays pending or is ignored by this wait.
    NoMatch,
    /// Something else wins this check first: an older signal, a better
    /// `latest` candidate, or an earlier source of the same `await`.
    Outranked,
    /// The wait's `supersedeThrough` cutoff retires the probe.
    Superseded,
    /// The probe would be moved to the dead-letter list.
    DeadLetter,
    /// Evaluation failed in the wait's own expressions; the step would fail.
    Error,
}

/// One check a waiter applies, in evaluation order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Check {
    /// What was checked: `org`, `subject`, `open`, `deadline`, `step`,
    /// `filter`, `name`, `orderBy`, `cutoff`, `schema`, `inbox`.
    pub check: String,
    /// Whether it passed.
    pub passed: bool,
    /// The value compared, or why it failed.
    pub detail: String,
}

impl Check {
    fn new(check: &str, passed: bool, detail: impl Into<String>) -> Self {
        Self {
            check: check.to_owned(),
            passed,
            detail: detail.into(),
        }
    }
}

/// How one waiter would treat the probe.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaiterExplanation {
    /// The waiting step's dotted path.
    pub step_path: String,
    /// `waitEvent`, `await` or `board`.
    pub kind: String,
    /// The `await` source index the explanation is about, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<usize>,
    /// The outcome.
    pub verdict: Verdict,
    /// The checks, in the order the engine applies them. Evaluation stops at
    /// the first failure, as the engine's does.
    pub checks: Vec<Check>,
    /// For `await`: what the step's next check would return (the winning
    /// source's output kind and id), whether or not the probe won.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub would_return: Option<Value>,
}

/// A running step the run is blocked on.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockedStep {
    /// The step's dotted path.
    pub step_path: String,
    /// The step type (`agent`, `await`, `waitEvent`, ...).
    pub step_type: String,
    /// When the attempt started.
    pub started_at: DateTime<Utc>,
}

/// The answer to "would this wake my run, and if not, why not?".
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainReport {
    /// The run explained: for a signal, the active run of the chain the
    /// requested run continued into, as delivery routes it.
    pub run_id: String,
    /// The run asked about, when delivery would follow continuations past it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followed_from: Option<String>,
    /// Its state.
    pub run_state: String,
    /// What was explained.
    pub probe: ExplainProbe,
    /// Whether any waiter would wake.
    pub wakes: bool,
    /// One line for humans.
    pub summary: String,
    /// Checks that apply before any waiter (signal schema, inbox, run state).
    pub delivery: Vec<Check>,
    /// Every waiter the probe could concern.
    pub waiters: Vec<WaiterExplanation>,
    /// The run's running steps, so an empty `waiters` still says what the run
    /// is waiting on.
    pub blocked_on: Vec<BlockedStep>,
    /// For a signal already in the inbox: its recorded status and detail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded: Option<Value>,
}

/// Builds the report for `probe` against run `id`. The connection must be
/// inside a transaction the caller rolls back.
pub(crate) async fn explain(
    c: &mut PgConnection,
    id: &str,
    probe: ExplainProbe,
) -> Result<ExplainReport, Problem> {
    let requested = workflow_runs::get(c, id)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| not_found("workflow run", id))?;
    // Signals follow `successorRunId` to the active run, as `signals::deliver`
    // routes them; an event wait belongs to the run that registered it.
    let run = match &probe {
        ExplainProbe::Event { .. } => requested.clone(),
        ExplainProbe::Signal { .. } | ExplainProbe::SignalId { .. } => {
            workflow_runs::follow(c, &requested.id, false)
                .await
                .map_err(into_problem)?
                .unwrap_or_else(|| requested.clone())
        }
    };
    let followed_from = (run.id != requested.id).then(|| requested.id.clone());
    let rows = workflow_steps::list_by_run(c, &run.id)
        .await
        .map_err(into_problem)?;
    let latest = graph::index_steps(&rows);
    let running: Vec<&WorkflowStepRow> = latest
        .values()
        .filter(|r| r.state == WorkflowStepState::Running)
        .collect();
    let blocked_on = running
        .iter()
        .map(|r| BlockedStep {
            step_path: r.step_path.clone(),
            step_type: r.step_type.clone(),
            started_at: r.started_at,
        })
        .collect();
    let mut report = ExplainReport {
        run_id: run.id.clone(),
        followed_from,
        run_state: run.state.as_str().to_owned(),
        probe: probe.clone(),
        wakes: false,
        summary: String::new(),
        delivery: vec![],
        waiters: vec![],
        blocked_on,
        recorded: None,
    };
    match &probe {
        ExplainProbe::Event { .. } if run.state.is_terminal() => {
            // `complete_wait` ignores a match for a run that has ended.
            report.delivery.push(Check::new(
                "run",
                false,
                format!(
                    "run is {}; a matching event completes nothing",
                    run.state.as_str()
                ),
            ));
        }
        ExplainProbe::Event { subject, event } => {
            report
                .delivery
                .push(Check::new("run", true, run.state.as_str()));
            let waits = event_waits_for_run(c, &run.id).await?;
            let now = Utc::now();
            for wait in &waits {
                let step_running = running.iter().any(|r| r.step_path == wait.step_path);
                report.waiters.push(explain_event_wait(
                    wait,
                    &run.org_id,
                    subject,
                    event,
                    step_running,
                    now,
                ));
            }
        }
        ExplainProbe::Signal { name, input } => {
            if run.state.is_terminal() {
                report.delivery.push(Check::new(
                    "run",
                    false,
                    format!("run is {}; delivery is rejected", run.state.as_str()),
                ));
            } else {
                report
                    .delivery
                    .push(Check::new("run", true, run.state.as_str()));
                let spec = crate::engine::load_spec_checked(c, &run)
                    .await
                    .map_err(|_| invalid_input("missing pinned workflow", vec![]))?;
                let schema = crate::signals::validate(&spec, name, input);
                report.delivery.push(Check::new(
                    "schema",
                    schema.is_ok(),
                    match &schema {
                        Ok(()) if spec.signals.contains_key(name) => "valid".to_owned(),
                        Ok(()) => "no schema declared for this signal".to_owned(),
                        Err(e) => format!(
                            "{e}; a direct send is refused with 400, a trigger delivery is dead-lettered"
                        ),
                    },
                ));
                if schema.is_ok() {
                    let pending = pending_count(c, &run.id).await?;
                    let room = pending < crate::signals::INBOX_CAPACITY;
                    report.delivery.push(Check::new(
                        "inbox",
                        room,
                        format!("{pending} of {} pending", crate::signals::INBOX_CAPACITY),
                    ));
                    if room {
                        let signal = insert_probe(c, &run, name, input).await?;
                        explain_signal(c, &run, &spec, &rows, &running, &signal, &mut report)
                            .await?;
                    }
                }
            }
        }
        ExplainProbe::SignalId { id: signal_id } => {
            let Some((signal, status, detail)) = load_signal(c, &run.id, signal_id).await? else {
                return Err(not_found("workflow signal", signal_id));
            };
            report.recorded = Some(json!({"status":status,"detail":detail}));
            if status == "pending" {
                let spec = crate::engine::load_spec_checked(c, &run)
                    .await
                    .map_err(|_| invalid_input("missing pinned workflow", vec![]))?;
                explain_signal(c, &run, &spec, &rows, &running, &signal, &mut report).await?;
            }
        }
    }
    report.wakes = report.waiters.iter().any(|w| w.verdict == Verdict::Wakes);
    report.summary = summarize(&report);
    Ok(report)
}

/// The pure `waitEvent` check, in the trigger consumer's order
/// ([`crate::WorkflowEngine::on_event`]).
pub(crate) fn explain_event_wait(
    wait: &EventWaitRow,
    org: &str,
    subject: &str,
    event: &Value,
    step_running: bool,
    now: DateTime<Utc>,
) -> WaiterExplanation {
    let mut checks = vec![];
    let mut verdict = Verdict::Wakes;
    let mut push = |check: Check| {
        let failed = !check.passed;
        checks.push(check);
        failed
    };
    let matched = if wait.subject.contains('*') || wait.subject.contains('>') {
        daimyo_machine::triggers::subject_matches(&wait.subject, subject)
    } else {
        wait.subject == subject
    };
    let stop = push(Check::new(
        "subject",
        matched,
        if matched {
            format!("`{subject}` (matches `{}`)", wait.subject)
        } else {
            format!("waits on `{}`, event arrives on `{subject}`", wait.subject)
        },
    )) || push(Check::new(
        "org",
        wait.org_id == org,
        if wait.org_id == org {
            org.to_owned()
        } else {
            format!("wait belongs to org `{}`", wait.org_id)
        },
    )) || push(Check::new(
        "open",
        wait.matched_at.is_none(),
        match wait.matched_at {
            None => "not yet matched".to_owned(),
            Some(at) => format!("already matched at {at}; an event completes a wait once"),
        },
    )) || push(Check::new(
        "deadline",
        wait.deadline.is_none_or(|d| d > now),
        match wait.deadline {
            None => "no deadline".to_owned(),
            Some(d) if d > now => format!("until {d}"),
            Some(d) => format!("deadline {d} passed; the step times out instead"),
        },
    )) || push(Check::new(
        "step",
        step_running,
        if step_running {
            "step is running".to_owned()
        } else {
            "the step that registered this wait is no longer running".to_owned()
        },
    ));
    if stop {
        verdict = Verdict::NoMatch;
    } else {
        let filter = filter_check(wait.filter.as_deref(), event);
        if filter.passed {
            checks.push(filter);
        } else {
            verdict = if filter.detail.starts_with("error:") {
                Verdict::Error
            } else {
                Verdict::NoMatch
            };
            checks.push(filter);
        }
    }
    WaiterExplanation {
        step_path: wait.step_path.clone(),
        kind: "waitEvent".to_owned(),
        source: None,
        verdict,
        checks,
        would_return: None,
    }
}

/// The `waitEvent` filter check. An evaluation error counts as no match in
/// the consumer (it is logged, never fatal), so the explanation says so.
fn filter_check(filter: Option<&str>, event: &Value) -> Check {
    let Some(source) = filter else {
        return Check::new("filter", true, "no filter");
    };
    let result = daimyo_expr::Expr::compile(source)
        .map_err(|err| format!("did not compile: {err}"))
        .and_then(|expr| {
            expr.eval_bool(&Scope::new().with_event(event.clone()), "waitEvent.filter")
                .map_err(|err| err.to_string())
        });
    match result {
        Ok(true) => Check::new("filter", true, format!("`{source}` is true")),
        Ok(false) => Check::new("filter", false, format!("`{source}` is false")),
        Err(e) => Check::new(
            "filter",
            false,
            format!("error: `{source}`: {e}; the consumer treats this as no match"),
        ),
    }
}

/// Explains `signal` (an inbox row, real or probe) against every running
/// `await`/`board` step.
async fn explain_signal(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    rows: &[WorkflowStepRow],
    running: &[&WorkflowStepRow],
    signal: &Value,
    report: &mut ExplainReport,
) -> Result<(), Problem> {
    let name = signal["name"].as_str().unwrap_or_default();
    let latest = graph::index_steps(rows);
    for row in running {
        let Some(step) = graph::find_step(spec, &row.step_path) else {
            continue;
        };
        let kind = match &step.kind {
            StepKind::Await(_) => "await",
            StepKind::Board(_) => "board",
            _ => continue,
        };
        let input = row.input.clone().unwrap_or(Value::Null);
        let sources: Vec<(usize, Value)> = input["any"]
            .as_array()
            .into_iter()
            .flatten()
            .cloned()
            .enumerate()
            .filter(|(_, s)| s["kind"] == "signal")
            .collect();
        if sources.is_empty() {
            continue;
        }
        let scope = graph::scope_at(spec, &run.input, &latest, &row.step_path)
            .map_err(|e| invalid_input(e, vec![]))?
            .with_run(crate::continuation::metadata(run));
        let mut outcome = dry_check(c, run, &row.step_path, &scope, &input, signal).await?;
        let winner = outcome
            .output
            .as_ref()
            .and_then(|output| winning_signal_source(&sources, &scope, output));
        if let (Some(i), Some(returned)) = (winner, outcome.returned.as_mut()) {
            returned["source"] = json!(i);
        }
        for (index, src) in sources {
            let checks = source_checks(&src, &scope, signal, name);
            let verdict = source_verdict(&checks, &outcome, index, winner);
            report.waiters.push(WaiterExplanation {
                step_path: row.step_path.clone(),
                kind: kind.to_owned(),
                source: Some(index),
                verdict,
                checks,
                would_return: outcome.returned.clone(),
            });
        }
    }
    Ok(())
}

/// What the engine's own check would do on its next pass.
#[derive(Debug, Default)]
struct DryOutcome {
    /// The step output, reduced to its kind, winning id and source index.
    returned: Option<Value>,
    /// The step output in full.
    output: Option<Value>,
    /// The step would fail with this error.
    error: Option<String>,
    /// The signal's status after the check (`pending`, `consumed`, ...).
    status: String,
    /// The detail the check recorded on the signal.
    detail: Value,
}

/// Runs [`crate::wait::check`] in a savepoint and rolls it back.
async fn dry_check(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    scope: &Scope,
    input: &Value,
    signal: &Value,
) -> Result<DryOutcome, Problem> {
    let mut sp = c.begin().await.map_err(into_problem)?;
    let result = crate::wait::check(run, path, scope, &mut sp, input).await;
    let mut outcome = DryOutcome::default();
    match result {
        Ok(Some(output)) => {
            outcome.returned = Some(reduce_output(&output, input));
            outcome.output = Some(output);
        }
        Ok(None) => {}
        Err(StartError::Step(e)) => outcome.error = Some(e),
        Err(StartError::Unavailable(p)) => {
            sp.rollback().await.map_err(into_problem)?;
            return Err(p);
        }
    }
    let id = signal["id"].as_str().unwrap_or_default();
    let (status, detail) = sqlx::query_as::<_, (String, Option<Value>)>(
        "SELECT status,detail FROM workflow_signals WHERE id=$1",
    )
    .bind(id)
    .fetch_one(&mut *sp)
    .await
    .map_err(into_problem)?;
    outcome.status = status;
    outcome.detail = detail.unwrap_or(Value::Null);
    sp.rollback().await.map_err(into_problem)?;
    Ok(outcome)
}

/// Keeps what identifies the winner, not the whole output. For a signal
/// output the source is set by [`winning_signal_source`], which can tell two
/// sources of the same name apart.
fn reduce_output(output: &Value, input: &Value) -> Value {
    let kind = output["kind"].clone();
    let source = (kind != "signal")
        .then(|| {
            input["any"]
                .as_array()
                .and_then(|srcs| srcs.iter().position(|s| s["kind"] == kind))
        })
        .flatten();
    let mut out = json!({"kind": kind});
    if let Some(i) = source {
        out["source"] = json!(i);
    }
    for key in ["id", "outcome", "deadline"] {
        if !output[key].is_null() {
            out[key] = output[key].clone();
        }
    }
    if let Some(list) = output["signals"].as_array() {
        out["ids"] = json!(list.iter().map(|s| s["id"].clone()).collect::<Vec<_>>());
    }
    out
}

/// The `await` source a signal output came from. [`crate::wait::check`]
/// returns from the first source, in declaration order, that selects
/// anything; a signal source selects the winner only if the winner passes its
/// name, filter, `orderBy` and cutoff. So the first signal source whose checks
/// the winner (the first of a `mode: all` list) passes is the one that won.
fn winning_signal_source(
    sources: &[(usize, Value)],
    scope: &Scope,
    output: &Value,
) -> Option<usize> {
    if output["kind"] != "signal" {
        return None;
    }
    let winner = if output["signals"].is_array() {
        &output["signals"][0]
    } else {
        output
    };
    let name = winner["name"].as_str().unwrap_or_default();
    sources
        .iter()
        .find(|(_, src)| {
            source_checks(src, scope, winner, name)
                .iter()
                .all(|c| c.passed)
        })
        .map(|(i, _)| *i)
}

/// The per-source checks for one signal, in the order
/// [`crate::signals::select`] applies them (filter, then `orderBy`, then the
/// cutoff), each evaluated on its own so a failure names the right check.
pub(crate) fn source_checks(src: &Value, scope: &Scope, signal: &Value, name: &str) -> Vec<Check> {
    let mut checks = vec![];
    let wanted = src["name"].as_str().unwrap_or_default();
    if wanted != name {
        checks.push(Check::new(
            "name",
            false,
            format!("source waits for `{wanted}`, signal is `{name}`"),
        ));
        return checks;
    }
    checks.push(Check::new("name", true, format!("`{name}`")));
    let scope = scope.clone().with_signal(signal.clone());
    if let Some(filter) = src["filter"].as_str() {
        let result = daimyo_expr::Expr::compile(filter)
            .map_err(|e| e.to_string())
            .and_then(|expr| {
                expr.eval_bool(&scope, "signal.filter")
                    .map_err(|e| e.to_string())
            });
        match result {
            Ok(true) => checks.push(Check::new("filter", true, format!("`{filter}` is true"))),
            Ok(false) => {
                checks.push(Check::new(
                    "filter",
                    false,
                    format!("`{filter}` is false; the signal stays pending for other waits"),
                ));
                return checks;
            }
            Err(e) => {
                checks.push(Check::new(
                    "filter",
                    false,
                    format!("error: `{filter}`: {e}"),
                ));
                return checks;
            }
        }
    }
    let order = match src["orderBy"].as_str() {
        Some(expr) => match graph::eval_input(expr, &scope, "signal.orderBy") {
            Ok(order) => {
                checks.push(Check::new("orderBy", true, format!("orders as {order}")));
                order
            }
            Err(e) => {
                checks.push(Check::new(
                    "orderBy",
                    false,
                    format!("error: `{expr}`: {e}"),
                ));
                return checks;
            }
        },
        None => signal["sequence"].clone(),
    };
    if !src["cutoff"].is_null() {
        let cmp = crate::signals::compare(&order, &src["cutoff"]);
        checks.push(Check::new(
            "cutoff",
            cmp == Some(std::cmp::Ordering::Greater),
            match cmp {
                Some(std::cmp::Ordering::Greater) => {
                    format!("{order} is above cutoff {}", src["cutoff"])
                }
                Some(_) => format!(
                    "{order} is at or below cutoff {}; superseded",
                    src["cutoff"]
                ),
                None => format!(
                    "{order} cannot be compared with cutoff {}; dead-lettered",
                    src["cutoff"]
                ),
            },
        ));
    }
    checks
}

/// Combines this source's own checks with what the engine's dry run did.
///
/// A source is judged by its own checks first: the signal's global status
/// after the dry run (consumed, superseded, dead-lettered) may have been
/// caused by another source, and only says something about this one once
/// this source would have taken the signal. `winner` is the source the step
/// returned from.
fn source_verdict(
    checks: &[Check],
    outcome: &DryOutcome,
    index: usize,
    winner: Option<usize>,
) -> Verdict {
    if let Some(failed) = checks.iter().find(|c| !c.passed) {
        return match failed.check.as_str() {
            "cutoff" if failed.detail.ends_with("dead-lettered") => Verdict::DeadLetter,
            "cutoff" => Verdict::Superseded,
            // An expression over the signal dead-letters it; one over the
            // step's own inputs fails the step.
            _ if failed.detail.starts_with("error:") && outcome.status == "dead_letter" => {
                Verdict::DeadLetter
            }
            _ if failed.detail.starts_with("error:") => Verdict::Error,
            _ => Verdict::NoMatch,
        };
    }
    if outcome.error.is_some() {
        return Verdict::Error;
    }
    match outcome.status.as_str() {
        "consumed" if winner == Some(index) => Verdict::Wakes,
        "superseded" if !outcome.detail["cutoff"].is_null() => Verdict::Superseded,
        "dead_letter" => Verdict::DeadLetter,
        // Consumed by another source, superseded by a `latest` winner, or
        // still pending behind an older signal or an earlier source.
        _ => Verdict::Outranked,
    }
}

fn summarize(report: &ExplainReport) -> String {
    if let Some(c) = report.delivery.iter().find(|c| !c.passed) {
        return format!("not delivered: {} ({})", c.check, c.detail);
    }
    if let Some(w) = report.waiters.iter().find(|w| w.verdict == Verdict::Wakes) {
        return format!("wakes {} `{}`", w.kind, w.step_path);
    }
    if report.waiters.is_empty() {
        let what = match &report.probe {
            ExplainProbe::Event { .. } => "no waitEvent is registered on this run",
            _ => "no running await has a signal source",
        };
        if let Some(rec) = &report.recorded
            && rec["status"] != "pending"
        {
            return format!("signal is {}: {}", rec["status"], rec["detail"]);
        }
        return if report.blocked_on.is_empty() {
            format!("{what}; nothing is running")
        } else {
            format!(
                "{what}; the run is blocked on {}",
                report
                    .blocked_on
                    .iter()
                    .map(|b| format!("{} `{}`", b.step_type, b.step_path))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
    }
    let w = report
        .waiters
        .iter()
        .find(|w| {
            w.verdict != Verdict::NoMatch || w.checks.iter().any(|c| c.passed && c.check == "name")
        })
        .unwrap_or(&report.waiters[0]);
    let reason = w
        .checks
        .iter()
        .find(|c| !c.passed)
        .map(|c| format!("{}: {}", c.check, c.detail))
        .or_else(|| {
            w.would_return
                .as_ref()
                .map(|r| format!("the step would return {r} first"))
        })
        .unwrap_or_default();
    format!(
        "does not wake {} `{}` ({:?}): {reason}",
        w.kind, w.step_path, w.verdict
    )
}

async fn event_waits_for_run(
    c: &mut PgConnection,
    run: &str,
) -> Result<Vec<EventWaitRow>, Problem> {
    let rows = sqlx::query_as::<
        _,
        (
            String,
            String,
            String,
            Option<String>,
            String,
            String,
            Option<DateTime<Utc>>,
            Option<DateTime<Utc>>,
            DateTime<Utc>,
        ),
    >(
        "SELECT id,org_id,subject,filter,workflow_run_id,step_path,deadline,matched_at,created_at \
         FROM event_waits WHERE workflow_run_id=$1 ORDER BY created_at",
    )
    .bind(run)
    .fetch_all(c)
    .await
    .map_err(into_problem)?;
    Ok(rows
        .into_iter()
        .map(
            |(
                id,
                org_id,
                subject,
                filter,
                workflow_run_id,
                step_path,
                deadline,
                matched_at,
                created_at,
            )| {
                EventWaitRow {
                    id,
                    org_id,
                    subject,
                    filter,
                    workflow_run_id,
                    step_path,
                    deadline,
                    matched_at,
                    created_at,
                }
            },
        )
        .collect())
}

async fn pending_count(c: &mut PgConnection, run: &str) -> Result<i64, Problem> {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM workflow_signals WHERE run_id=$1 AND status='pending'",
    )
    .bind(run)
    .fetch_one(c)
    .await
    .map_err(into_problem)
}

/// Inserts the probe as a pending signal; the caller rolls it back.
async fn insert_probe(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    name: &str,
    input: &Value,
) -> Result<Value, Problem> {
    let id = ulid::Ulid::generate().to_string();
    let name = daimyo_store::jsonb::text(name);
    let input = daimyo_store::jsonb::value(input).map_err(into_problem)?;
    let seq = sqlx::query_scalar::<_, i64>(
        "INSERT INTO workflow_signals(id,org_id,run_id,sender,receipt_key,name,input,status,receipt_run_id) \
         VALUES($1,$2,$3,'daimyo:explain',NULL,$4,$5,'pending',$3) RETURNING seq",
    )
    .bind(&id)
    .bind(&run.org_id)
    .bind(&run.id)
    .bind(&*name)
    .bind(&*input)
    .fetch_one(c)
    .await
    .map_err(into_problem)?;
    Ok(json!({"id":id,"input":input,"name":name,"sequence":seq}))
}

/// A signal of the chain ending at `head`, by id: continuation carries
/// pending signals forward, and history stays on the run that settled them.
async fn load_signal(
    c: &mut PgConnection,
    head: &str,
    id: &str,
) -> Result<Option<(Value, String, Value)>, Problem> {
    let row = sqlx::query_as::<_, (Value, String, Option<Value>)>(
        "WITH RECURSIVE chain AS (SELECT id FROM workflow_runs WHERE id=$1 \
           UNION ALL SELECT r.id FROM workflow_runs r JOIN chain c ON r.successor_run_id=c.id) \
         SELECT jsonb_build_object('id',id,'input',input,'name',name,'sequence',seq),status,detail \
         FROM workflow_signals WHERE run_id IN (SELECT id FROM chain) AND id=$2",
    )
    .bind(head)
    .bind(id)
    .fetch_optional(c)
    .await
    .map_err(into_problem)?;
    Ok(row.map(|(s, status, detail)| (s, status, detail.unwrap_or(Value::Null))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;

    fn wait(filter: Option<&str>) -> EventWaitRow {
        EventWaitRow {
            id: "w1".into(),
            org_id: "seven30".into(),
            subject: "daimyo.seven30.ext.ci".into(),
            filter: filter.map(str::to_owned),
            workflow_run_id: "r1".into(),
            step_path: "steps.ci".into(),
            deadline: None,
            matched_at: None,
            created_at: Utc::now(),
        }
    }

    fn event(status: &str) -> Value {
        json!({"id":"e1","source":"ci","type":"daimyo.ext.v1","specversion":"1.0","data":{"status":status}})
    }

    #[test]
    fn matching_event_wakes_with_every_check_listed() {
        let w = wait(Some("event.data.status == 'passed'"));
        let got = explain_event_wait(
            &w,
            "seven30",
            &w.subject,
            &event("passed"),
            true,
            Utc::now(),
        );
        assert_eq!(got.verdict, Verdict::Wakes);
        let names: Vec<_> = got.checks.iter().map(|c| c.check.as_str()).collect();
        assert_eq!(
            names,
            ["subject", "org", "open", "deadline", "step", "filter"]
        );
        assert!(got.checks.iter().all(|c| c.passed));
    }

    #[test]
    fn first_failing_check_stops_evaluation() {
        let w = wait(Some("event.data.status == 'passed'"));
        let got = explain_event_wait(
            &w,
            "seven30",
            "daimyo.seven30.ext.deploy",
            &event("passed"),
            true,
            Utc::now(),
        );
        assert_eq!(got.verdict, Verdict::NoMatch);
        assert_eq!(got.checks.len(), 1);
        assert!(
            got.checks[0]
                .detail
                .contains("waits on `daimyo.seven30.ext.ci`")
        );

        let got = explain_event_wait(&w, "other", &w.subject, &event("passed"), true, Utc::now());
        assert_eq!(got.checks.last().unwrap().check, "org");
    }

    #[test]
    fn false_filter_and_broken_filter_are_told_apart() {
        let w = wait(Some("event.data.status == 'passed'"));
        let got = explain_event_wait(
            &w,
            "seven30",
            &w.subject,
            &event("failed"),
            true,
            Utc::now(),
        );
        assert_eq!(got.verdict, Verdict::NoMatch);
        assert!(got.checks.last().unwrap().detail.contains("is false"));

        let w = wait(Some("event.data.missing.deeper == 1"));
        let got = explain_event_wait(
            &w,
            "seven30",
            &w.subject,
            &event("failed"),
            true,
            Utc::now(),
        );
        assert_eq!(got.verdict, Verdict::Error);
        assert!(
            got.checks
                .last()
                .unwrap()
                .detail
                .contains("treats this as no match")
        );
    }

    #[test]
    fn matched_expired_and_stale_waits_do_not_wake() {
        let now = Utc::now();
        let mut w = wait(None);
        w.matched_at = Some(now);
        let got = explain_event_wait(&w, "seven30", &w.subject, &event("x"), true, now);
        assert_eq!(
            (got.verdict, got.checks.last().unwrap().check.as_str()),
            (Verdict::NoMatch, "open")
        );

        let mut w = wait(None);
        w.deadline = Some(now - TimeDelta::seconds(1));
        let got = explain_event_wait(&w, "seven30", &w.subject, &event("x"), true, now);
        assert_eq!(got.checks.last().unwrap().check, "deadline");

        let w = wait(None);
        let got = explain_event_wait(&w, "seven30", &w.subject, &event("x"), false, now);
        assert_eq!(got.checks.last().unwrap().check, "step");
    }

    fn signal(revision: i64) -> Value {
        json!({"id":"s1","name":"draft.revised","sequence":3,"input":{"draft":{"id":"d1","revision":revision}}})
    }

    #[test]
    fn signal_source_checks_follow_select_order() {
        let scope = Scope::new().with_input(json!({"draft":{"id":"d1"}}));
        let src = json!({"kind":"signal","name":"draft.revised","mode":"latest",
            "filter":"signal.input.draft.id == input.draft.id",
            "orderBy":"signal.input.draft.revision","cutoff":7});

        let checks = source_checks(&src, &scope, &signal(12), "draft.revised");
        let names: Vec<_> = checks.iter().map(|c| c.check.as_str()).collect();
        assert_eq!(names, ["name", "filter", "orderBy", "cutoff"]);
        assert!(checks.iter().all(|c| c.passed));

        let checks = source_checks(&src, &scope, &signal(6), "draft.revised");
        let cutoff = checks.last().unwrap();
        assert!(!cutoff.passed && cutoff.detail.contains("superseded"));

        let checks = source_checks(&src, &scope, &signal(12), "draft.other");
        assert_eq!(checks.len(), 1);
        assert!(!checks[0].passed);

        let mut other = signal(12);
        other["input"]["draft"]["id"] = json!("d2");
        let checks = source_checks(&src, &scope, &other, "draft.revised");
        assert!(checks.last().unwrap().detail.contains("stays pending"));
    }

    #[test]
    fn verdict_prefers_what_the_engine_did() {
        let checks = vec![Check::new("name", true, "")];
        let consumed = DryOutcome {
            status: "consumed".into(),
            detail: json!({"path":"steps.w"}),
            ..Default::default()
        };
        assert_eq!(
            source_verdict(&checks, &consumed, 1, Some(1)),
            Verdict::Wakes
        );
        let timer_won = DryOutcome {
            returned: Some(json!({"kind":"timer","source":0})),
            status: "pending".into(),
            ..Default::default()
        };
        assert_eq!(
            source_verdict(&checks, &timer_won, 1, None),
            Verdict::Outranked
        );
        let cut = DryOutcome {
            status: "superseded".into(),
            detail: json!({"path":"steps.w","cutoff":7}),
            ..Default::default()
        };
        assert_eq!(source_verdict(&checks, &cut, 1, None), Verdict::Superseded);
        let lost_latest = DryOutcome {
            status: "superseded".into(),
            detail: json!({"path":"steps.w","winner":"s2"}),
            ..Default::default()
        };
        assert_eq!(
            source_verdict(&checks, &lost_latest, 1, None),
            Verdict::Outranked
        );
        let failed = vec![Check::new("filter", false, "`x` is false")];
        let idle = DryOutcome {
            status: "pending".into(),
            ..Default::default()
        };
        assert_eq!(source_verdict(&failed, &idle, 1, None), Verdict::NoMatch);
    }

    /// Review finding 2: two sources share a name; the earlier one's filter
    /// rejects the signal, the later one takes it.
    #[test]
    fn same_name_sources_credit_the_source_whose_filter_passed() {
        let scope = Scope::new();
        let sources = vec![
            (
                0,
                json!({"kind":"signal","name":"edit","filter":"signal.input.doc == 'a'"}),
            ),
            (1, json!({"kind":"signal","name":"edit"})),
        ];
        let probe =
            json!({"id":"p","name":"edit","sequence":4,"input":{"doc":"b"},"kind":"signal"});
        assert_eq!(winning_signal_source(&sources, &scope, &probe), Some(1));
        let consumed = DryOutcome {
            status: "consumed".into(),
            detail: json!({"path":"steps.w","winner":"p"}),
            ..Default::default()
        };
        let first = source_checks(&sources[0].1, &scope, &probe, "edit");
        let second = source_checks(&sources[1].1, &scope, &probe, "edit");
        assert_eq!(
            source_verdict(&first, &consumed, 0, Some(1)),
            Verdict::NoMatch
        );
        assert_eq!(
            source_verdict(&second, &consumed, 1, Some(1)),
            Verdict::Wakes
        );

        // `mode: all` outputs are attributed by their first signal.
        let all = json!({"kind":"signal","signals":[probe.clone()]});
        assert_eq!(winning_signal_source(&sources, &scope, &all), Some(1));
        assert_eq!(
            winning_signal_source(&sources, &scope, &json!({"kind":"timer"})),
            None
        );
    }

    /// Review finding 3: an unrelated source is judged by its own name check,
    /// whatever another source did with the signal.
    #[test]
    fn an_unrelated_source_is_no_match_whatever_happened_to_the_signal() {
        let checks = source_checks(
            &json!({"kind":"signal","name":"other"}),
            &Scope::new(),
            &signal(12),
            "draft.revised",
        );
        for (status, detail) in [
            ("consumed", json!({"path":"steps.w"})),
            ("superseded", json!({"path":"steps.w","cutoff":7})),
            ("dead_letter", json!({"path":"steps.w","error":"x"})),
        ] {
            let outcome = DryOutcome {
                status: status.into(),
                detail,
                ..Default::default()
            };
            assert_eq!(
                source_verdict(&checks, &outcome, 0, Some(1)),
                Verdict::NoMatch,
                "{status}"
            );
        }
    }

    /// Review finding 4: a passing filter and a failing `orderBy` name the
    /// `orderBy`; a signal-dependent error is a dead letter.
    #[test]
    fn an_order_by_error_is_labelled_order_by() {
        let src = json!({"kind":"signal","name":"draft.revised","mode":"latest",
            "filter":"signal.input.draft.id == 'd1'","orderBy":"signal.input.draft.missing.deeper"});
        let checks = source_checks(&src, &Scope::new(), &signal(12), "draft.revised");
        let names: Vec<_> = checks
            .iter()
            .map(|c| (c.check.as_str(), c.passed))
            .collect();
        assert_eq!(
            names,
            [("name", true), ("filter", true), ("orderBy", false)]
        );
        assert!(checks[2].detail.starts_with("error:"));
        let lettered = DryOutcome {
            status: "dead_letter".into(),
            detail: json!({"path":"steps.w","error":"x"}),
            ..Default::default()
        };
        assert_eq!(
            source_verdict(&checks, &lettered, 0, None),
            Verdict::DeadLetter
        );
        let step_failed = DryOutcome {
            status: "pending".into(),
            error: Some("bad".into()),
            ..Default::default()
        };
        assert_eq!(
            source_verdict(&checks, &step_failed, 0, None),
            Verdict::Error
        );
    }

    #[test]
    fn reduced_output_finds_non_signal_sources_by_kind() {
        let input = json!({"any":[{"kind":"signal","name":"a"},{"kind":"timer"}]});
        let timer = json!({"kind":"timer","outcome":"timed_out","deadline":"2000-01-01T00:00:00Z"});
        assert_eq!(reduce_output(&timer, &input)["source"], 1);
        // Signal sources are attributed by `winning_signal_source` instead.
        let all = json!({"kind":"signal","signals":[{"id":"s1","name":"a"}]});
        assert_eq!(
            reduce_output(&all, &input),
            json!({"kind":"signal","ids":["s1"]})
        );
    }

    #[test]
    fn probe_parses_from_api_shape() {
        let p: ExplainProbe = serde_json::from_value(json!({"kind":"signal","name":"go"})).unwrap();
        assert_eq!(
            p,
            ExplainProbe::Signal {
                name: "go".into(),
                input: Value::Null
            }
        );
        let p: ExplainProbe =
            serde_json::from_value(json!({"kind":"signalId","id":"01X"})).unwrap();
        assert_eq!(p, ExplainProbe::SignalId { id: "01X".into() });
    }
}
