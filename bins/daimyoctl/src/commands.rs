//! The command implementations of `daimyoctl`.

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{self, Client};
use crate::output::{Format, Page, print, print_json};
use crate::{
    AgentsAction, ApprovalsAction, SandboxAction, SessionsAction, TasksAction, WorkflowsAction,
};

/// An agent as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct AgentDoc {
    /// The agent's name.
    pub name: String,
    /// The project the agent belongs to.
    pub project: String,
    /// What the agent does.
    #[serde(default)]
    pub description: Option<String>,
    /// The agent's revisions.
    #[serde(default)]
    pub revisions: Vec<RevisionDoc>,
    /// The agent's endpoints.
    #[serde(default)]
    pub endpoints: Vec<EndpointDoc>,
}

/// A revision as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct RevisionDoc {
    /// Revision id.
    pub id: String,
    /// Whether the revision is ready.
    pub ready: bool,
    /// The revision's content hash: the task fingerprint (§15.1).
    #[serde(default, rename = "contentHash")]
    pub content_hash: String,
}

/// An endpoint as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct EndpointDoc {
    /// Endpoint name.
    pub name: String,
    /// The revision the endpoint routes to.
    pub revision: String,
    /// Canary revision, when the endpoint splits traffic.
    #[serde(default, rename = "canaryRevision")]
    pub canary_revision: Option<String>,
    /// Share of new tasks routed to the canary, 0–100.
    #[serde(default, rename = "canaryWeight")]
    pub canary_weight: Option<i32>,
}

/// A task as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct TaskDoc {
    /// Task id.
    id: String,
    /// Owning organization.
    org: String,
    /// Project the agent belongs to.
    project: String,
    /// Agent the task executes.
    agent: String,
    /// Operation the task invokes.
    operation: String,
    /// Revision the task pins.
    revision: String,
    /// Current state.
    state: String,
    /// Why the task failed, once it has.
    #[serde(default, rename = "failureReason")]
    failure_reason: Option<String>,
    /// When the task must be finished by.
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
pub async fn agents(
    client: &Client,
    action: AgentsAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        AgentsAction::Ls { org: action } => {
            let org = crate::resolve_org(action, org)?;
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
        AgentsAction::Get { org: action, agent } => {
            let org = crate::resolve_org(action, org)?;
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

/// Starts a task and, when asked, follows it to its terminal state.
pub async fn run(
    client: &Client,
    target: &str,
    file: &std::path::Path,
    follow: bool,
    endpoint: Option<String>,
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

    let task: TaskDoc = client
        .post_with_key(
            &format!(
                "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{operation}/tasks"
            ),
            Some(&json!({ "input": input, "endpoint": endpoint })),
            &key,
        )
        .await?;

    if format == Format::Json {
        print_json(&task, format);
    } else {
        println!("task {} is {}", task.id, task.state);
    }

    if !follow {
        return Ok(ExitCode::SUCCESS);
    }
    let path = format!("/v1/tasks/{}/events", task.id);
    let mut final_state = task.state.clone();
    client
        .follow(&path, None, |_sequence, event_type, data| {
            print_event(event_type, data, format);
            if event_type == daimyo_types::events::TASK_STATE_V1
                && let Some(state) = client::frame_state(data)
            {
                final_state = state.to_owned();
            }
            client::task_frame_is_terminal(event_type, data)
        })
        .await?;

    if final_state == "succeeded" {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("task {} ended {final_state}", task.id);
        Err(anyhow::anyhow!("task {} ended {final_state}", task.id))
    }
}

/// Lists, reads, streams or cancels tasks.
pub async fn tasks(
    client: &Client,
    action: TasksAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        TasksAction::Ls {
            org: action,
            project,
            agent,
            state,
            limit,
        } => {
            let org = crate::resolve_org(action, org)?;
            let mut query = format!("/v1/tasks?org={org}&limit={limit}");
            if let Some(project) = project {
                query.push_str(&format!("&project={project}"));
            }
            if let Some(agent) = agent {
                query.push_str(&format!("&agent={agent}"));
            }
            if let Some(state) = state {
                query.push_str(&format!("&state={state}"));
            }
            let page: Page<TaskDoc> = client.get(&query).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("ID", |r: &TaskDoc| r.id.clone()),
                    ("AGENT", |r: &TaskDoc| r.agent.clone()),
                    ("OPERATION", |r: &TaskDoc| r.operation.clone()),
                    ("REVISION", |r: &TaskDoc| r.revision.clone()),
                    ("STATE", |r: &TaskDoc| r.state.clone()),
                ],
                format,
            );
        }
        TasksAction::Get { id } => {
            let task: TaskDoc = client.get(&format!("/v1/tasks/{id}")).await?;
            print_json(&task, format);
        }
        TasksAction::Events { id, after } => {
            client
                .follow(
                    &format!("/v1/tasks/{id}/events"),
                    after,
                    |_sequence, event_type, data| {
                        print_event(event_type, data, format);
                        client::task_frame_is_terminal(event_type, data)
                    },
                )
                .await?;
        }
        TasksAction::Cancel { id } => {
            let task: TaskDoc = client.post(&format!("/v1/tasks/{id}:cancel"), None).await?;
            if format == Format::Json {
                print_json(&task, format);
            } else {
                println!("task {} is {}", task.id, task.state);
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
/// One line of the chat REPL.
#[derive(Debug, PartialEq, Eq)]
enum ChatLine {
    /// A message for the agent.
    Message(String),
    /// `/interrupt`: cancel the running turn and send the rest.
    Interrupt(String),
    /// `/close`: end the session.
    Close,
    /// `/quit`: leave without closing.
    Quit,
}

/// Classifies one REPL line (§14.4).
fn chat_line(line: &str) -> Option<ChatLine> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }
    if line == "/quit" {
        return Some(ChatLine::Quit);
    }
    if line == "/close" {
        return Some(ChatLine::Close);
    }
    if let Some(rest) = line.strip_prefix("/interrupt") {
        return Some(ChatLine::Interrupt(rest.trim().to_owned()));
    }
    Some(ChatLine::Message(line.to_owned()))
}

/// A session as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct SessionDoc {
    id: String,
    agent: String,
    operation: String,
    state: String,
    owner: String,
    #[serde(rename = "nextTurn")]
    next_turn: u32,
}

/// A turn as the messages route returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct TurnDoc {
    session: SessionDoc,
    task: TaskDoc,
    turn: u32,
}

/// Holds a conversation with `<org>/<project>/<agent>.<operation>` (§14.4).
///
/// Creates the session (or continues `--session`), then reads stdin: each
/// line is a turn whose events are streamed as they arrive. `/interrupt`
/// cancels the running turn, `/close` ends the session, `/quit` leaves.
pub async fn chat(
    client: &Client,
    target: &str,
    session: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    format: Format,
) -> Result<ExitCode> {
    chat_from(
        client,
        target,
        session,
        idle_ttl,
        max_lifetime,
        format,
        tokio::io::stdin(),
    )
    .await
}

/// Runs [`chat`] with `reader` as its stdin, so tests script the REPL.
pub async fn chat_from(
    client: &Client,
    target: &str,
    session: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    format: Format,
    reader: impl tokio::io::AsyncRead + Unpin,
) -> Result<ExitCode> {
    let (org, project, agent, operation) = parse_target(target)?;
    let session = match session {
        Some(session) => session,
        None => {
            let created: SessionDoc = client
                .post_with_key(
                    &format!("/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions"),
                    Some(&json!({
                        "operation": operation,
                        "idleTtl": idle_ttl,
                        "maxLifetime": max_lifetime,
                    })),
                    &ulid::Ulid::generate().to_string(),
                )
                .await?;
            if format == Format::Json {
                print_json(&created, format);
            } else {
                println!("session {} is {}", created.id, created.state);
            }
            created.id
        }
    };

    let mut lines = tokio::io::BufReader::new(reader).lines();
    use tokio::io::AsyncBufReadExt;
    while let Some(line) = lines.next_line().await.context("stdin could not be read")? {
        match chat_line(&line) {
            None => {}
            Some(ChatLine::Quit) => return Ok(ExitCode::SUCCESS),
            Some(ChatLine::Close) => {
                let closed: SessionDoc = client
                    .post(&format!("/v1/sessions/{session}:close"), None)
                    .await?;
                if format == Format::Table {
                    println!("session {} is {}", closed.id, closed.state);
                }
                return Ok(ExitCode::SUCCESS);
            }
            Some(ChatLine::Message(text)) => {
                send_turn(client, &session, &text, false, format).await?;
            }
            Some(ChatLine::Interrupt(text)) => {
                send_turn(client, &session, &text, true, format).await?;
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Sends one turn and streams its events until the turn's task ends.
async fn send_turn(
    client: &Client,
    session: &str,
    text: &str,
    interrupt: bool,
    format: Format,
) -> Result<()> {
    let turn: TurnDoc = client
        .post_with_key(
            &format!("/v1/sessions/{session}/messages"),
            Some(&json!({ "input": { "text": text }, "interrupt": interrupt })),
            &ulid::Ulid::generate().to_string(),
        )
        .await?;
    if format == Format::Table {
        println!("turn {} task {}", turn.turn, turn.task.id);
    }
    let path = format!("/v1/tasks/{}/events", turn.task.id);
    client
        .follow(&path, None, |_sequence, event_type, data| {
            print_event(event_type, data, format);
            client::task_frame_is_terminal(event_type, data)
        })
        .await
}

/// Lists, reads, closes or upgrades sessions.
pub async fn sessions(
    client: &Client,
    action: SessionsAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        SessionsAction::Ls {
            org: action,
            agent,
            state,
            limit,
        } => {
            let org = crate::resolve_org(action, org)?;
            let mut query = format!("/v1/sessions?org={org}&limit={limit}");
            if let Some(agent) = agent {
                query.push_str(&format!("&agent={agent}"));
            }
            if let Some(state) = state {
                query.push_str(&format!("&state={state}"));
            }
            let page: Page<SessionDoc> = client.get(&query).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("ID", |s: &SessionDoc| s.id.clone()),
                    ("AGENT", |s: &SessionDoc| s.agent.clone()),
                    ("OPERATION", |s: &SessionDoc| s.operation.clone()),
                    ("STATE", |s: &SessionDoc| s.state.clone()),
                    ("TURN", |s: &SessionDoc| s.next_turn.to_string()),
                ],
                format,
            );
        }
        SessionsAction::Get { id } => {
            let session: SessionDoc = client.get(&format!("/v1/sessions/{id}")).await?;
            print_json(&session, format);
        }
        SessionsAction::Close { id } => {
            let session: SessionDoc = client
                .post(&format!("/v1/sessions/{id}:close"), None)
                .await?;
            if format == Format::Json {
                print_json(&session, format);
            } else {
                println!("session {} is {}", session.id, session.state);
            }
        }
        SessionsAction::Upgrade { id } => {
            let session: SessionDoc = client
                .post(&format!("/v1/sessions/{id}:upgrade"), None)
                .await?;
            if format == Format::Json {
                print_json(&session, format);
            } else {
                println!("session {} upgraded", session.id);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Renders one streamed CloudEvent: a human line under `table`, the raw
/// event document under `json`.
fn print_event(event_type: &str, event: &Value, format: Format) {
    if format == Format::Json {
        println!("{}", serde_json::to_string(event).unwrap_or_default());
        return;
    }
    let sequence = event.get("sequence").and_then(Value::as_i64).unwrap_or(0);
    let summary = match event.get("data") {
        Some(data) => serde_json::to_string(data).unwrap_or_default(),
        None => String::new(),
    };
    println!("{sequence:>4}  {event_type:<24} {summary}");
}

/// A workflow run as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct WorkflowRunDoc {
    /// Workflow run id.
    id: String,
    /// Owning organization.
    #[serde(default)]
    org: String,
    /// Project the workflow belongs to.
    #[serde(default)]
    project: String,
    /// Workflow the run executes.
    #[serde(default)]
    workflow: String,
    /// Definition generation the run pins.
    #[serde(default)]
    generation: Option<i64>,
    /// Current state.
    #[serde(default)]
    state: String,
    /// Why the run failed, once it has.
    #[serde(default)]
    failure: Option<Value>,
    /// The workflow's result, once succeeded.
    #[serde(default)]
    output: Option<Value>,
    /// The workflow's input.
    #[serde(default)]
    input: Option<Value>,
    /// When the run was created.
    #[serde(default, rename = "createdAt")]
    created_at: Option<String>,
    /// When the run was last updated.
    #[serde(default, rename = "updatedAt")]
    updated_at: Option<String>,
    /// When the run ended, once it has.
    #[serde(default, rename = "endedAt")]
    ended_at: Option<String>,
}

/// Starts, reads, streams or cancels workflow runs.
pub async fn workflows(
    client: &Client,
    action: WorkflowsAction,
    format: Format,
) -> Result<ExitCode> {
    match action {
        WorkflowsAction::Start {
            target,
            file,
            idempotency_key,
        } => {
            let (org, project, workflow) = parse_workflow_target(&target)?;
            let input: Value =
                serde_json::from_str(&std::fs::read_to_string(&file).with_context(|| {
                    format!("the input file {} could not be read", file.display())
                })?)
                .context("the input file is not valid JSON")?;
            let key = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());
            let task: WorkflowRunDoc = client
                .post_with_key(
                    &format!("/v1/orgs/{org}/projects/{project}/workflows/{workflow}/tasks"),
                    Some(&json!({ "input": input })),
                    &key,
                )
                .await?;
            if format == Format::Json {
                print_json(&task, format);
            } else {
                print(
                    &Page::from_items(vec![task]),
                    &[
                        ("ID", |r: &WorkflowRunDoc| r.id.clone()),
                        ("WORKFLOW", |r: &WorkflowRunDoc| r.workflow.clone()),
                        ("STATE", |r: &WorkflowRunDoc| r.state.clone()),
                    ],
                    format,
                );
            }
        }
        WorkflowsAction::Get { id } => {
            let task: WorkflowRunDoc = client.get(&format!("/v1/workflow-runs/{id}")).await?;
            print_json(&task, format);
        }
        WorkflowsAction::Events { id, after } => {
            // JetStream sequences fit i64 for any realistic stream.
            let after = after.map(|after| i64::try_from(after).unwrap_or(i64::MAX));
            client
                .follow(
                    &format!("/v1/workflow-runs/{id}/events"),
                    after,
                    |_sequence, event_type, data| {
                        print_event(event_type, data, format);
                        client::workflow_frame_is_terminal(event_type, data)
                    },
                )
                .await?;
        }
        WorkflowsAction::Cancel { id } => {
            let task: WorkflowRunDoc = client
                .post(&format!("/v1/workflow-runs/{id}:cancel"), None)
                .await?;
            if format == Format::Json {
                print_json(&task, format);
            } else {
                println!("workflow run {} is {}", task.id, task.state);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Parses `<org>/<project>/<workflow>`.
fn parse_workflow_target(target: &str) -> Result<(String, String, String)> {
    let mut parts = target.split('/');
    let org = parts.next().context("the target has no organization")?;
    let project = parts.next().context("the target has no project")?;
    let workflow = parts.next().context("the target has no workflow")?;
    if parts.next().is_some() {
        bail!("the target has too many path segments");
    }
    Ok((org.to_owned(), project.to_owned(), workflow.to_owned()))
}

/// An approval as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct ApprovalDoc {
    /// Approval id.
    id: String,
    /// Owning organization.
    #[serde(default)]
    org: String,
    /// Project the approval belongs to.
    #[serde(default)]
    project: String,
    /// The workflow run waiting on this approval.
    #[serde(default, rename = "workflowRunId")]
    workflow_run_id: Option<String>,
    /// The step waiting on this approval.
    #[serde(default, rename = "stepPath")]
    step_path: Option<String>,
    /// What the approval asks of a human.
    #[serde(default)]
    title: String,
    /// Longer instructions, when any.
    #[serde(default)]
    description: Option<String>,
    /// Who may resolve the approval.
    #[serde(default)]
    assignees: Vec<String>,
    /// The decisions the approval accepts.
    #[serde(default)]
    decisions: Vec<String>,
    /// Current state.
    #[serde(default)]
    state: String,
    /// The decision, once resolved.
    #[serde(default)]
    decision: Option<String>,
    /// The submitted values, once resolved.
    #[serde(default)]
    values: Option<Value>,
    /// Who resolved the approval, once resolved.
    #[serde(default, rename = "resolvedBy")]
    resolved_by: Option<String>,
    /// When the approval expires, when it does.
    #[serde(default, rename = "expiresAt")]
    expires_at: Option<String>,
    /// When the approval was created.
    #[serde(default, rename = "createdAt")]
    created_at: Option<String>,
}

/// Lists or resolves approvals.
pub async fn approvals(
    client: &Client,
    action: ApprovalsAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        ApprovalsAction::Ls {
            org: action,
            assignee,
            state,
            limit,
        } => {
            let org = crate::resolve_org(action, org)?;
            let mut query = format!("/v1/approvals?org={org}&limit={limit}");
            if let Some(assignee) = assignee {
                query.push_str(&format!("&assignee={assignee}"));
            }
            if let Some(state) = state {
                query.push_str(&format!("&state={state}"));
            }
            let page: Page<ApprovalDoc> = client.get(&query).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("ID", |t: &ApprovalDoc| t.id.clone()),
                    ("TITLE", |t: &ApprovalDoc| t.title.clone()),
                    ("STATE", |t: &ApprovalDoc| t.state.clone()),
                ],
                format,
            );
        }
        ApprovalsAction::Resolve {
            id,
            decision,
            values,
        } => {
            let values = read_values(&values)?;
            let approval: ApprovalDoc = client
                .post(
                    &format!("/v1/approvals/{id}:resolve"),
                    Some(&json!({ "decision": decision, "values": values })),
                )
                .await?;
            if format == Format::Json {
                print_json(&approval, format);
            } else {
                println!("approval {} is {}", approval.id, approval.state);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Reads `--values` as `@path.json` (a file) or inline JSON.
fn read_values(spec: &str) -> Result<Value> {
    if let Some(path) = spec.strip_prefix('@') {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("the values file {path} could not be read"))?;
        return serde_json::from_str(&text).context("the values file is not valid JSON");
    }
    let trimmed = spec.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return serde_json::from_str(spec).context("the values are not valid JSON");
    }
    bail!("the values must be @path.json or inline JSON");
}

/// A sandbox as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct SandboxDoc {
    /// Sandbox id.
    id: String,
    /// Current state.
    #[serde(default)]
    state: String,
    /// The class the sandbox was created from.
    #[serde(default)]
    class: String,
    /// The owner: the task id or the principal `sub`.
    #[serde(default)]
    owner: String,
    /// When the sandbox expires.
    #[serde(default, rename = "expiresAt")]
    expires_at: Option<String>,
}

/// Creates, uses or deletes sandboxes (§14.4).
pub async fn sandbox(
    client: &Client,
    action: SandboxAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        SandboxAction::Create {
            org: action,
            class,
            ttl,
            label,
            idempotency_key,
        } => {
            let org = crate::resolve_org(action, org)?;
            let key = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());
            let labels = label
                .iter()
                .filter_map(|entry| {
                    entry
                        .split_once('=')
                        .map(|(key, value)| (key.to_owned(), Value::String(value.to_owned())))
                })
                .collect::<serde_json::Map<String, Value>>();
            let mut body = serde_json::Map::new();
            body.insert("class".to_owned(), Value::String(class.clone()));
            if let Some(ttl) = ttl {
                body.insert("ttl".to_owned(), Value::String(ttl));
            }
            body.insert("labels".to_owned(), Value::Object(labels));
            let doc: SandboxDoc = client
                .post_with_key(
                    &format!("/v1/orgs/{org}/sandboxes"),
                    Some(&Value::Object(body)),
                    &key,
                )
                .await?;
            if format == Format::Json {
                print_json(&doc, format);
            } else {
                println!("sandbox {} is {}", doc.id, doc.state);
            }
        }
        SandboxAction::Exec {
            id,
            cwd,
            env,
            timeout,
            command,
        } => {
            let env_map = env
                .iter()
                .filter_map(|entry| {
                    entry
                        .split_once('=')
                        .map(|(key, value)| (key.to_owned(), Value::String(value.to_owned())))
                })
                .collect::<serde_json::Map<String, Value>>();
            let mut body = serde_json::Map::new();
            body.insert(
                "command".to_owned(),
                Value::Array(command.into_iter().map(Value::String).collect()),
            );
            if let Some(cwd) = cwd {
                body.insert("cwd".to_owned(), Value::String(cwd));
            }
            body.insert("env".to_owned(), Value::Object(env_map));
            if let Some(timeout) = timeout {
                body.insert("timeoutSeconds".to_owned(), Value::Number(timeout.into()));
            }
            let mut exit_code = Some(0);
            let mut timed_out = false;
            client
                .post_sse(
                    &format!("/v1/sandboxes/{id}/exec"),
                    &Value::Object(body),
                    |event_type, data| {
                        let data_text = data.get("data").and_then(Value::as_str).unwrap_or("");
                        let decoded = match data.get("encoding").and_then(Value::as_str) {
                            Some("base64") => base64_decode(data_text),
                            _ => data_text.as_bytes().to_vec(),
                        };
                        match event_type {
                            "stdout" => {
                                use std::io::Write;
                                let _ = std::io::stdout().write_all(&decoded);
                            }
                            "stderr" => {
                                use std::io::Write;
                                let _ = std::io::stderr().write_all(&decoded);
                            }
                            "exit" => {
                                exit_code = data
                                    .get("exitCode")
                                    .and_then(Value::as_i64)
                                    .map(|code| code as i32);
                                timed_out = data
                                    .get("timedOut")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);
                            }
                            _ => {}
                        }
                    },
                )
                .await?;
            if timed_out {
                eprintln!("command timed out");
                return Err(anyhow::anyhow!("command timed out"));
            }
            match exit_code {
                Some(0) | None => {}
                Some(code) => return Err(anyhow::anyhow!("command exited {code}")),
            }
        }
        SandboxAction::Cp {
            recursive,
            src,
            dst,
        } => {
            let (src_id, src_path) = split_sandbox_path(&src);
            let (dst_id, dst_path) = split_sandbox_path(&dst);
            match (src_id, dst_id) {
                (Some(id), None) => {
                    // Download: sandbox path to a local path.
                    let src_path =
                        src_path.context("a sandbox source needs <id>:/workspace/path")?;
                    if recursive {
                        let query = url_encode(&src_path);
                        let bytes = client
                            .get_bytes(&format!("/v1/sandboxes/{id}/archive?path={query}"))
                            .await?;
                        extract_tar(&bytes, std::path::Path::new(&dst))?;
                    } else {
                        let bytes = client
                            .get_bytes(&format!(
                                "/v1/sandboxes/{id}/files/{}",
                                url_encode(&src_path)
                            ))
                            .await?;
                        std::fs::write(&dst, &bytes).with_context(|| {
                            format!("the local file {dst} could not be written")
                        })?;
                    }
                }
                (None, Some(id)) => {
                    // Upload: a local path to a sandbox path.
                    let dst_path =
                        dst_path.context("a sandbox target needs <id>:/workspace/path")?;
                    if recursive {
                        let bytes = build_tar(std::path::Path::new(&src))?;
                        let query = url_encode(&dst_path);
                        client
                            .put_bytes(&format!("/v1/sandboxes/{id}/archive?path={query}"), bytes)
                            .await?;
                    } else {
                        let bytes = std::fs::read(&src)
                            .with_context(|| format!("the local file {src} could not be read"))?;
                        client
                            .put_bytes(
                                &format!("/v1/sandboxes/{id}/files/{}", url_encode(&dst_path)),
                                bytes,
                            )
                            .await?;
                    }
                }
                (Some(_), Some(_)) => {
                    bail!("copying between two sandboxes is not supported");
                }
                (None, None) => {
                    bail!("one side of the copy must be a sandbox path <id>:/workspace/path");
                }
            }
        }
        SandboxAction::Rm { id } => {
            client.delete(&format!("/v1/sandboxes/{id}")).await?;
            if format == Format::Json {
                print_json(&json!({ "id": id, "deleted": true }), format);
            } else {
                println!("sandbox {id} deleted");
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Splits `<id>:/workspace/path` into its sandbox id and guest path.
///
/// Returns `(None, None)` when `spec` is a local path.
fn split_sandbox_path(spec: &str) -> (Option<String>, Option<String>) {
    let (id, path) = match spec.split_once(':') {
        Some((id, path)) => (id, path),
        None => return (None, None),
    };
    if id.is_empty() || id.contains('/') || path.is_empty() {
        return (None, None);
    }
    (Some(id.to_owned()), Some(path.to_owned()))
}

/// Percent-encodes a file or archive path for a query string or URL segment.
fn url_encode(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for byte in path.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(*byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Decodes base64 exec output; invalid input becomes an empty chunk.
fn base64_decode(data: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() / 4 * 3);
    let mut bits: u32 = 0;
    let mut width = 0;
    for byte in data.bytes() {
        let digit = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => break,
            _ => continue,
        } as u32;
        bits = (bits << 6) | digit;
        width += 6;
        if width >= 8 {
            width -= 8;
            out.push(((bits >> width) & 0xFF) as u8);
        }
    }
    out
}

/// Extracts a tar archive into `dir`, creating it when absent.
fn extract_tar(bytes: &[u8], dir: &std::path::Path) -> Result<()> {
    std::fs::create_dir_all(dir)
        .with_context(|| format!("the directory {} could not be created", dir.display()))?;
    let mut archive = tar::Archive::new(bytes);
    archive
        .unpack(dir)
        .with_context(|| format!("the archive could not be unpacked into {}", dir.display()))?;
    Ok(())
}

/// Packs `dir` (or a single file) into a tar archive.
fn build_tar(path: &std::path::Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut archive = tar::Builder::new(&mut bytes);
    if path.is_dir() {
        archive
            .append_dir_all(".", path)
            .with_context(|| format!("the directory {} could not be packed", path.display()))?;
    } else {
        let name = path
            .file_name()
            .context("the file has no name")?
            .to_string_lossy()
            .into_owned();
        archive
            .append_path_with_name(path, name)
            .with_context(|| format!("the file {} could not be packed", path.display()))?;
    }
    archive
        .into_inner()
        .context("the archive could not be finished")?;
    Ok(bytes)
}
