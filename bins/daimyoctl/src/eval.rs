//! `daimyoctl eval compare`: mean score per fingerprint (§15.3, M5 F6).
//!
//! An evaluation workflow run's output carries the evaluator's per-row
//! scores; each score record names the endpoint whose runs produced the
//! scored output. This command resolves each endpoint to the revision it
//! pins and each revision to its content hash — the run's fingerprint
//! (§15.1) — groups the scores by fingerprint and prints the mean.
//!
//! The endpoint mapping is exact when the endpoints pin revisions, which is
//! how the shipped `deploy/examples/evaluate.yaml` workflow is meant to be
//! used. A canary endpoint splitting traffic between two revisions has no
//! single fingerprint: weight 100 resolves to the canary revision, weight 0
//! to the pinned one, and anything in between is rejected.

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;

use crate::EvalAction;
use crate::client::Client;
use crate::commands::AgentDoc;
use crate::output::{Format, Page};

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

/// The mean score of one fingerprint.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct FingerprintSummary {
    /// The revision content hash (`fingerprint` of §15.1).
    pub fingerprint: String,
    /// Endpoints that resolved to this fingerprint.
    pub endpoints: Vec<String>,
    /// Mean score over the fingerprint's rows.
    pub mean: f64,
    /// How many rows the mean covers.
    pub rows: usize,
}

/// Compares one evaluation workflow run: mean score per fingerprint.
pub async fn compare(client: &Client, id: &str, format: Format) -> Result<ExitCode> {
    let (run, agent) = fetch(client, id).await?;
    let records = collect_scores(run.output.as_ref().unwrap_or(&Value::Null));
    if records.is_empty() {
        bail!("the workflow run output carries no evaluator scores");
    }
    let summaries = summarize(&records, &agent)?;
    println!("{}", render(&summaries, format));
    Ok(ExitCode::SUCCESS)
}

/// A workflow run, as the API returns it; only the fields `compare` reads.
#[derive(Debug, Deserialize)]
struct WorkflowRunDoc {
    /// Owning organization.
    #[serde(default)]
    org: String,
    /// Current state.
    #[serde(default)]
    state: String,
    /// The workflow's result, once succeeded.
    #[serde(default)]
    output: Option<Value>,
    /// The validated input.
    #[serde(default)]
    input: Value,
}

/// Fetches the workflow run and the agent it evaluated.
async fn fetch(client: &Client, id: &str) -> Result<(WorkflowRunDoc, AgentDoc)> {
    let run: WorkflowRunDoc = client.get(&format!("/v1/workflow-runs/{id}")).await?;
    if run.state != "succeeded" {
        bail!("the workflow run is {}, not succeeded", run.state);
    }
    let agent = run
        .input
        .get("agent")
        .and_then(Value::as_str)
        .context("the workflow run input names no agent")?
        .to_owned();
    // `agents/{agent}` answers a page holding the one agent.
    let page: Page<AgentDoc> = client
        .get(&format!("/v1/orgs/{}/agents/{agent}", run.org))
        .await?;
    let agent = page
        .items
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("the evaluated agent is gone"))?;
    Ok((run, agent))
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

/// Groups score records by fingerprint through the agent's endpoints.
pub fn summarize(records: &[ScoreRecord], agent: &AgentDoc) -> Result<Vec<FingerprintSummary>> {
    let mut summaries: Vec<FingerprintSummary> = Vec::new();
    for record in records {
        let endpoint = agent
            .endpoints
            .iter()
            .find(|endpoint| endpoint.name == record.endpoint)
            .with_context(|| {
                format!(
                    "the agent has no endpoint {:?}; the evaluation ran before it was renamed",
                    record.endpoint
                )
            })?;
        let revision = match (endpoint.canary_revision.as_deref(), endpoint.canary_weight) {
            (Some(canary), Some(100)) => canary.to_owned(),
            (_, Some(weight)) if weight > 0 => {
                bail!(
                    "endpoint {:?} splits traffic (weight {weight}); pin both endpoints before comparing",
                    record.endpoint
                );
            }
            _ => endpoint.revision.clone(),
        };
        let fingerprint = agent
            .revisions
            .iter()
            .find(|candidate| candidate.id == revision)
            .map(|candidate| candidate.content_hash.clone())
            .with_context(|| format!("revision {revision} is gone from the agent"))?;
        match summaries
            .iter_mut()
            .find(|summary| summary.fingerprint == fingerprint)
        {
            Some(summary) => {
                if !summary.endpoints.contains(&record.endpoint) {
                    summary.endpoints.push(record.endpoint.clone());
                }
                summary.rows += 1;
                summary.mean += (record.score - summary.mean) / summary.rows as f64;
            }
            None => summaries.push(FingerprintSummary {
                fingerprint,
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
    let rows: Vec<Vec<String>> = summaries
        .iter()
        .map(|summary| {
            vec![
                summary.fingerprint.clone(),
                summary.endpoints.join(","),
                format!("{:.2}", summary.mean),
                summary.rows.to_string(),
            ]
        })
        .collect();
    let mut widths = [
        "FINGERPRINT".len(),
        "ENDPOINTS".len(),
        "MEAN".len(),
        "ROWS".len(),
    ];
    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(cell.len());
        }
    }
    let mut out = String::new();
    out.push_str(&format!(
        "{:<f$}  {:<e$}  {:<m$}  {:<r$}\n",
        "FINGERPRINT",
        "ENDPOINTS",
        "MEAN",
        "ROWS",
        f = widths[0],
        e = widths[1],
        m = widths[2],
        r = widths[3]
    ));
    for row in rows {
        out.push_str(&format!(
            "{:<f$}  {:<e$}  {:<m$}  {:<r$}\n",
            row[0],
            row[1],
            row[2],
            row[3],
            f = widths[0],
            e = widths[1],
            m = widths[2],
            r = widths[3]
        ));
    }
    out
}
