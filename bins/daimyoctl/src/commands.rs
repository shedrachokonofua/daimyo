//! The command implementations of `daimyoctl`.

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{self, Client};
use crate::output::{Format, Page, print, print_json};
use crate::{AgentsAction, RunsAction};

/// An agent as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct AgentDoc {
    /// The agent's name.
    name: String,
    /// The project the agent belongs to.
    project: String,
    /// What the agent does.
    #[serde(default)]
    description: Option<String>,
    /// The agent's revisions.
    #[serde(default)]
    revisions: Vec<RevisionDoc>,
    /// The agent's endpoints.
    #[serde(default)]
    endpoints: Vec<EndpointDoc>,
}

/// A revision as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct RevisionDoc {
    /// Revision id.
    id: String,
    /// Whether the revision is ready.
    ready: bool,
}

/// An endpoint as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct EndpointDoc {
    /// Endpoint name.
    name: String,
    /// The revision the endpoint routes to.
    revision: String,
}

/// A run as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct RunDoc {
    /// Run id.
    id: String,
    /// Owning organization.
    org: String,
    /// Project the agent belongs to.
    project: String,
    /// Agent the run executes.
    agent: String,
    /// Operation the run invokes.
    operation: String,
    /// Revision the run pins.
    revision: String,
    /// Current state.
    state: String,
    /// Why the run failed, once it has.
    #[serde(default, rename = "failureReason")]
    failure_reason: Option<String>,
    /// When the run must be finished by.
    deadline: String,
    /// The agent's result, once succeeded.
    #[serde(default)]
    result: Option<serde_json::Value>,
    /// The agent's blocked report, once `needs_review`.
    #[serde(default)]
    blocked: Option<serde_json::Value>,
}

/// Runs the OIDC device flow and caches the resulting token.
pub async fn login(issuer: &str, client_id: &str) -> Result<()> {
    let http = reqwest::Client::new();
    let base = issuer.trim_end_matches('/');

    let discovery: Value = http
        .get(format!("{base}/.well-known/openid-configuration"))
        .send()
        .await
        .context("the issuer's discovery document could not be fetched")?
        .error_for_status()
        .context("the issuer rejected the discovery request")?
        .json()
        .await
        .context("the discovery document was not JSON")?;
    let device_endpoint = discovery
        .get("device_authorization_endpoint")
        .and_then(Value::as_str)
        .context("the issuer publishes no device_authorization_endpoint")?
        .to_owned();
    let token_endpoint = discovery
        .get("token_endpoint")
        .and_then(Value::as_str)
        .context("the issuer publishes no token_endpoint")?
        .to_owned();

    let device: Value = http
        .post(&device_endpoint)
        .form(&[("client_id", client_id), ("scope", "openid profile")])
        .send()
        .await
        .context("the device authorization request failed")?
        .error_for_status()
        .context("the issuer rejected the device authorization")?
        .json()
        .await
        .context("the device authorization response was not JSON")?;
    let device_code = device
        .get("device_code")
        .and_then(Value::as_str)
        .context("the issuer returned no device_code")?
        .to_owned();
    let user_code = device
        .get("user_code")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let verification_uri = device
        .get("verification_uri")
        .or_else(|| device.get("verification_uri_complete"))
        .and_then(Value::as_str)
        .unwrap_or(base)
        .to_owned();
    let interval = device.get("interval").and_then(Value::as_u64).unwrap_or(5);

    println!("Visit {verification_uri} and enter code {user_code}");
    let token = loop {
        tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
        let response = http
            .post(&token_endpoint)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ("device_code", device_code.as_str()),
                ("client_id", client_id),
            ])
            .send()
            .await
            .context("the token request failed")?;
        let body: Value = response.json().await.unwrap_or(Value::Null);
        match body.get("access_token").and_then(Value::as_str) {
            Some(token) => break token.to_owned(),
            None => match body.get("error").and_then(Value::as_str) {
                Some("authorization_pending") | Some("slow_down") => continue,
                Some(other) => bail!("the issuer refused the device flow: {other}"),
                None => bail!("the issuer returned no access token"),
            },
        }
    };

    client::store_token(&token)?;
    println!("logged in; the token is cached in ~/.config/daimyoctl/token");
    Ok(())
}

/// Lists or reads agents.
pub async fn agents(client: &Client, action: AgentsAction, format: Format) -> Result<ExitCode> {
    match action {
        AgentsAction::Ls { org } => {
            let page: Page<AgentDoc> = client.get(&format!("/v1/orgs/{org}/agents")).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("NAME", |a: &AgentDoc| a.name.clone()),
                    ("PROJECT", |a: &AgentDoc| a.project.clone()),
                    ("REVISION", |a: &AgentDoc| {
                        a.revisions
                            .first()
                            .map(|r| r.id.clone())
                            .unwrap_or_else(|| "-".to_owned())
                    }),
                    ("DESCRIPTION", |a: &AgentDoc| {
                        a.description.clone().unwrap_or_default()
                    }),
                ],
                format,
            );
        }
        AgentsAction::Get { org, agent } => {
            let page: Page<AgentDoc> = client
                .get(&format!("/v1/orgs/{org}/agents/{agent}"))
                .await?;
            let doc = page
                .items
                .into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("agent {agent} not found in org {org}"))?;
            if format == Format::Json {
                print_json(&doc, format);
            } else {
                print(
                    &Page::from_items(vec![doc]),
                    &[
                        ("NAME", |a: &AgentDoc| a.name.clone()),
                        ("PROJECT", |a: &AgentDoc| a.project.clone()),
                    ],
                    format,
                );
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Starts a run and, when asked, follows it to its terminal state.
pub async fn run(
    client: &Client,
    target: &str,
    file: &std::path::Path,
    follow: bool,
    idempotency_key: Option<String>,
    format: Format,
) -> Result<ExitCode> {
    let (org, project, agent, operation) = parse_target(target)?;
    let input: Value = serde_json::from_str(
        &std::fs::read_to_string(file)
            .with_context(|| format!("the input file {} could not be read", file.display()))?,
    )
    .context("the input file is not valid JSON")?;
    let key = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());

    let run: RunDoc = client
        .post_with_key(
            &format!(
                "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{operation}/runs"
            ),
            Some(&json!({ "input": input })),
            &key,
        )
        .await?;

    if format == Format::Json {
        print_json(&run, format);
    } else {
        println!("run {} is {}", run.id, run.state);
    }

    if !follow {
        return Ok(ExitCode::SUCCESS);
    }
    let path = format!("/v1/runs/{}/events", run.id);
    let mut final_state = run.state.clone();
    client
        .events(&path, |_sequence, event_type, data| {
            print_event(event_type, data);
            if event_type == "daimyo.run.state.v1"
                && let Some(state) = data
                    .get("data")
                    .and_then(|d| d.get("state"))
                    .and_then(Value::as_str)
            {
                final_state = state.to_owned();
            }
        })
        .await?;

    if final_state == "succeeded" {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("run {} ended {final_state}", run.id);
        Err(anyhow::anyhow!("run {} ended {final_state}", run.id))
    }
}

/// Lists, reads, streams or cancels runs.
pub async fn runs(client: &Client, action: RunsAction, format: Format) -> Result<ExitCode> {
    match action {
        RunsAction::Ls {
            org,
            project,
            agent,
            state,
            limit,
        } => {
            let mut query = format!("/v1/runs?org={org}&limit={limit}");
            if let Some(project) = project {
                query.push_str(&format!("&project={project}"));
            }
            if let Some(agent) = agent {
                query.push_str(&format!("&agent={agent}"));
            }
            if let Some(state) = state {
                query.push_str(&format!("&state={state}"));
            }
            let page: Page<RunDoc> = client.get(&query).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("ID", |r: &RunDoc| r.id.clone()),
                    ("AGENT", |r: &RunDoc| r.agent.clone()),
                    ("OPERATION", |r: &RunDoc| r.operation.clone()),
                    ("STATE", |r: &RunDoc| r.state.clone()),
                ],
                format,
            );
        }
        RunsAction::Get { id } => {
            let run: RunDoc = client.get(&format!("/v1/runs/{id}")).await?;
            print_json(&run, format);
        }
        RunsAction::Events { id, after } => {
            let path = match after {
                Some(after) => format!("/v1/runs/{id}/events?after={after}"),
                None => format!("/v1/runs/{id}/events"),
            };
            client
                .events(&path, |sequence, event_type, data| {
                    let _ = sequence;
                    print_event(event_type, data);
                })
                .await?;
        }
        RunsAction::Cancel { id } => {
            let run: RunDoc = client.post(&format!("/v1/runs/{id}:cancel"), None).await?;
            if format == Format::Json {
                print_json(&run, format);
            } else {
                println!("run {} is {}", run.id, run.state);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Parses `<org>/<project>/<agent>.<operation>`.
fn parse_target(target: &str) -> Result<(String, String, String, String)> {
    let (path, operation) = target
        .rsplit_once('.')
        .context("the target must be <org>/<project>/<agent>.<operation>")?;
    let mut parts = path.split('/');
    let org = parts.next().context("the target has no organization")?;
    let project = parts.next().context("the target has no project")?;
    let agent = parts.next().context("the target has no agent")?;
    if parts.next().is_some() {
        bail!("the target has too many path segments");
    }
    Ok((
        org.to_owned(),
        project.to_owned(),
        agent.to_owned(),
        operation.to_owned(),
    ))
}

/// Renders one streamed CloudEvent.
fn print_event(event_type: &str, event: &Value) {
    let sequence = event.get("sequence").and_then(Value::as_i64).unwrap_or(0);
    let summary = match event.get("data") {
        Some(data) => serde_json::to_string(data).unwrap_or_default(),
        None => String::new(),
    };
    println!("{sequence:>4}  {event_type:<24} {summary}");
}
