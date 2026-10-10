//! `daimyoctl eval compare`: mean score per fingerprint (§15.3, M5 F6).
//!
//! An evaluation workflow run's output carries the evaluator's per-row
//! scores; each score record names the endpoint whose runs produced the
//! scored output. The run's step tasks say which revision each task on that
//! endpoint actually pinned, and its content hash — the fingerprint (§15.1).
//! This command groups the scores by fingerprint and prints the mean.
//!
//! The revisions come from the run itself, not from what the agent's
//! endpoints resolve to now, so the comparison holds after an endpoint moves
//! or the agent is deleted. An endpoint whose tasks ran revisions of
//! different content during the run (a canary split, or a move mid-run) has
//! no single fingerprint, and its scores are rejected.

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;

use crate::EvalAction;
use crate::client::Client;
use crate::output::Format;

/// Runs the `eval` subcommands.
pub async fn eval(client: &Client, action: EvalAction, format: Format) -> Result<ExitCode> {
    match action {
        EvalAction::Compare { id } => compare(client, &id, format).await,
    }
}

/// One evaluator score, as the evaluate workflow's output records it.
#[derive(Clone, Debug, PartialEq)]
pub struct ScoreRecord {
    /// Endpoint name whose runs the score covers.
    pub endpoint: String,
    /// The evaluator's score.
    pub score: f64,
}

/// One task a workflow run's `agent` step started, as `GET
/// /v1/workflow-runs/{id}` lists it (`stepTasks`).
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepTask {
    /// Dotted path of the step that started the task.
    #[serde(default)]
    pub step_path: String,
    /// The task's agent.
    pub agent: String,
    /// The endpoint the task was admitted on, when recorded.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// The revision the task pinned.
    pub revision: String,
    /// The revision's content hash.
    #[serde(default)]
    pub fingerprint: Option<String>,
}

/// The mean score of one fingerprint.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct FingerprintSummary {
    /// The revision content hash (`fingerprint` of §15.1).
    pub fingerprint: String,
    /// The revisions the run's tasks pinned with this fingerprint.
    pub revisions: Vec<String>,
    /// Endpoints whose tasks ran this fingerprint.
    pub endpoints: Vec<String>,
    /// Mean score over the fingerprint's rows.
    pub mean: f64,
    /// How many rows the mean covers.
    pub rows: usize,
}

/// Compares one evaluation workflow run: mean score per fingerprint.
pub async fn compare(client: &Client, id: &str, format: Format) -> Result<ExitCode> {
    let summaries = compare_run(client, id).await?;
    println!("{}", render(&summaries, format));
    Ok(ExitCode::SUCCESS)
}

/// Reads workflow run `id` and summarizes its scores by the fingerprints
/// its step tasks ran.
pub async fn compare_run(client: &Client, id: &str) -> Result<Vec<FingerprintSummary>> {
    let run: WorkflowRunDoc = client.get(&format!("/v1/workflow-runs/{id}")).await?;
    if run.state != "succeeded" {
        bail!("the workflow run is {}, not succeeded", run.state);
    }
    let agent = run
        .input
        .get("agent")
        .and_then(Value::as_str)
        .context("the workflow run input names no agent")?;
    let records = collect_scores(run.output.as_ref().unwrap_or(&Value::Null));
    if records.is_empty() {
        bail!("the workflow run output carries no evaluator scores");
    }
    summarize(&records, agent, &run.step_tasks)
}

/// A workflow run, as the API returns it; only the fields `compare` reads.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowRunDoc {
    /// Current state.
    #[serde(default)]
    state: String,
    /// The workflow's result, once succeeded.
    #[serde(default)]
    output: Option<Value>,
    /// The validated input.
    #[serde(default)]
    input: Value,
    /// The tasks the run's `agent` steps started.
    #[serde(default)]
    step_tasks: Vec<StepTask>,
}

/// Collects every evaluator score record in a workflow output.
///
/// A score record is any object carrying an `endpoint` string and a `score`
/// number — the shape the `score-evaluator` example emits — so the walk is
/// independent of the evaluate workflow's step ids. Parents first: when
/// several endpoints resolve to one fingerprint their insertion order stays
/// stable.
pub fn collect_scores(output: &Value) -> Vec<ScoreRecord> {
    let mut records = Vec::new();
    walk(output, &mut records);
    records
}

/// Gathers score records depth-first, arrays in order.
fn walk(value: &Value, records: &mut Vec<ScoreRecord>) {
    match value {
        Value::Object(map) => {
            if let (Some(Value::String(endpoint)), Some(Value::Number(score))) =
                (map.get("endpoint"), map.get("score"))
                && let Some(score) = score.as_f64()
            {
                records.push(ScoreRecord {
                    endpoint: endpoint.clone(),
                    score,
                });
                return;
            }
            for value in map.values() {
                walk(value, records);
            }
        }
        Value::Array(items) => {
            for value in items {
                walk(value, records);
            }
        }
        _ => {}
    }
}

/// The fingerprint and revisions `agent`'s tasks on `endpoint` ran.
fn endpoint_fingerprint(
    endpoint: &str,
    agent: &str,
    tasks: &[StepTask],
) -> Result<(String, Vec<String>)> {
    let mut revisions: Vec<&str> = Vec::new();
    let mut fingerprints: Vec<&str> = Vec::new();
    for task in tasks
        .iter()
        .filter(|task| task.agent == agent && task.endpoint.as_deref() == Some(endpoint))
    {
        let hash = task.fingerprint.as_deref().with_context(|| {
            format!(
                "revision {} of {agent} (step {}) has no content hash",
                task.revision, task.step_path
            )
        })?;
        if !fingerprints.contains(&hash) {
            fingerprints.push(hash);
        }
        if !revisions.contains(&task.revision.as_str()) {
            revisions.push(&task.revision);
        }
    }
    match fingerprints.as_slice() {
        [] => bail!("the workflow run lists no task of {agent} on endpoint {endpoint:?}"),
        [fingerprint] => Ok((
            (*fingerprint).to_owned(),
            revisions.into_iter().map(str::to_owned).collect(),
        )),
        _ => bail!(
            "endpoint {endpoint:?} ran revisions of different content during the run ({}); \
             its scores have no single fingerprint, so pin the endpoint before evaluating",
            revisions.join(", ")
        ),
    }
}

/// Groups score records by the fingerprint of the revisions the run's tasks
/// of `agent` pinned on each record's endpoint.
pub fn summarize(
    records: &[ScoreRecord],
    agent: &str,
    tasks: &[StepTask],
) -> Result<Vec<FingerprintSummary>> {
    let mut summaries: Vec<FingerprintSummary> = Vec::new();
    for record in records {
        let (fingerprint, revisions) = endpoint_fingerprint(&record.endpoint, agent, tasks)?;
        match summaries
            .iter_mut()
            .find(|summary| summary.fingerprint == fingerprint)
        {
            Some(summary) => {
                if !summary.endpoints.contains(&record.endpoint) {
                    summary.endpoints.push(record.endpoint.clone());
                }
                for revision in revisions {
                    if !summary.revisions.contains(&revision) {
                        summary.revisions.push(revision);
                    }
                }
                summary.rows += 1;
                summary.mean += (record.score - summary.mean) / summary.rows as f64;
            }
            None => summaries.push(FingerprintSummary {
                fingerprint,
                revisions,
                endpoints: vec![record.endpoint.clone()],
                mean: record.score,
                rows: 1,
            }),
        }
    }
    Ok(summaries)
}

/// Renders the per-fingerprint means as `format` dictates.
///
/// Tables need an aligned writer, so the table path formats into the same
/// grid the other commands print; returning the text keeps the function
/// testable without capturing stdout.
pub fn render(summaries: &[FingerprintSummary], format: Format) -> String {
    if format == Format::Json {
        return serde_json::to_string_pretty(&summaries).unwrap_or_default();
    }
    let header = ["FINGERPRINT", "REVISIONS", "ENDPOINTS", "MEAN", "ROWS"];
    let rows: Vec<[String; 5]> = summaries
        .iter()
        .map(|summary| {
            [
                summary.fingerprint.clone(),
                summary.revisions.join(","),
                summary.endpoints.join(","),
                format!("{:.2}", summary.mean),
                summary.rows.to_string(),
            ]
        })
        .collect();
    let mut widths = header.map(str::len);
    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(cell.len());
        }
    }
    let line = |cells: [&str; 5]| {
        let mut line = cells
            .iter()
            .zip(widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect::<Vec<_>>()
            .join("  ");
        line.push('\n');
        line
    };
    let mut out = line(header);
    for row in &rows {
        out.push_str(&line([&row[0], &row[1], &row[2], &row[3], &row[4]]));
    }
    out
}
