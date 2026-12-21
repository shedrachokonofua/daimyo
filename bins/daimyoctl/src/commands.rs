//! The command implementations of `daimyoctl`.

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{self, Client};
use crate::output::{Format, Page, print, print_json};
use crate::{
    AgentsAction, ApprovalsAction, AttestationsAction, AuditAction, BundlesAction, FilesAction,
    MemoryAction, ProjectsAction, SandboxAction, SchedulesAction, SessionAlarmsAction,
    SessionsAction, StoresAction, SwarmsAction, TasksAction, WorkflowsAction,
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
    /// Labels from the Agent CR's metadata; empty when unlabeled.
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    /// Session opt-in and bounds from the Agent spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions: Option<daimyo_types::crd::SessionsSpec>,
    /// Trust boundary; absent values default to private.
    #[serde(default)]
    pub trust: daimyo_types::crd::AgentTrust,
    /// The harness's primary model alias.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Declared operation calls.
    #[serde(default)]
    pub calls: Vec<String>,
    /// Grant names and kinds only.
    #[serde(default)]
    pub grants: Vec<AgentGrantDoc>,
    /// The agent's revisions.
    #[serde(default)]
    pub revisions: Vec<RevisionDoc>,
    /// The agent's endpoints.
    #[serde(default)]
    pub endpoints: Vec<EndpointDoc>,
}

/// A grant summary with no credential-bearing configuration.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct AgentGrantDoc {
    /// Declared grant name.
    pub name: String,
    /// Capability kind, without upstream or credential configuration.
    pub kind: String,
}

#[cfg(test)]
mod agent_doc_tests {
    use super::AgentDoc;
    use serde_json::json;

    #[test]
    fn agent_json_preserves_safe_configuration_summaries() {
        let doc: AgentDoc = serde_json::from_value(json!({
            "name":"worker", "project":"personal", "trust":"external",
            "model":"safe-model", "calls":["personal/worker/ask"],
            "grants":[{"name":"web", "kind":"http"}]
        }))
        .unwrap();
        let output = serde_json::to_value(doc).unwrap();
        assert_eq!(output["trust"], "external");
        assert_eq!(output["model"], "safe-model");
        assert_eq!(output["calls"], json!(["personal/worker/ask"]));
        assert_eq!(output["grants"], json!([{"name":"web", "kind":"http"}]));
        let empty: AgentDoc =
            serde_json::from_value(json!({"name":"worker", "project":"personal"})).unwrap();
        let output = serde_json::to_value(empty).unwrap();
        assert_eq!(output["trust"], "private");
        assert_eq!(output["calls"], json!([]));
        assert_eq!(output["grants"], json!([]));
        assert!(output.get("model").is_none());
    }

    #[test]
    fn agent_json_preserves_labels_and_session_opt_in() {
        let doc: AgentDoc = serde_json::from_value(json!({
            "name": "orion", "project": "personal",
            "labels": {"orion.shdr.ch/thread": "chat"},
            "sessions": {"enabled": true, "idleTtl": "1h", "maxLifetime": "7d"},
        }))
        .unwrap();
        let output = serde_json::to_value(doc).unwrap();
        assert_eq!(output["labels"], json!({"orion.shdr.ch/thread": "chat"}));
        assert_eq!(
            output["sessions"],
            json!({"enabled": true, "idleTtl": "1h", "maxLifetime": "7d"})
        );
        let empty: AgentDoc =
            serde_json::from_value(json!({"name": "worker", "project": "personal"})).unwrap();
        let output = serde_json::to_value(empty).unwrap();
        assert_eq!(output["labels"], json!({}));
        assert!(output.get("sessions").is_none());
    }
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
    /// When the revision was retired because its agent was deleted (§6.5).
    #[serde(default, rename = "retiredAt", skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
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
    /// Who or what started the task, as recorded at admission.
    trigger: daimyo_types::task::TriggerInfo,
    /// Current state.
    state: String,
    /// Why the task failed, once it has.
    #[serde(default, rename = "failureReason")]
    failure_reason: Option<String>,
    /// What went wrong, in the words of the agent or the launcher.
    #[serde(default, rename = "failureMessage")]
    failure_message: Option<String>,
    /// When the task must be finished by.
    deadline: String,
    /// The agent's result, once succeeded.
    #[serde(default)]
    result: Option<serde_json::Value>,
    /// The agent's blocked report, once `needs_review`.
    #[serde(default)]
    blocked: Option<serde_json::Value>,
}

#[cfg(test)]
mod task_doc_tests {
    use super::*;

    #[test]
    fn task_json_preserves_required_trigger_in_get_and_list() {
        let trigger = json!({"kind": "schedule", "by": "schedule:seven30/agent/echo/hourly"});
        let mut wire = json!({
            "id": "01JA0EXK2CHVARG90P8QW3S7D6", "org": "seven30",
            "project": "marrow", "agent": "echo", "operation": "say",
            "revision": "r-1", "state": "admitted",
            "deadline": "2026-10-09T01:00:00Z", "trigger": trigger,
        });
        let task: TaskDoc = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&task).unwrap()["trigger"], trigger);
        let page: Page<TaskDoc> =
            serde_json::from_value(json!({"items": [wire.clone()], "nextCursor": null})).unwrap();
        assert_eq!(
            serde_json::to_value(Page::from_items(page.items)).unwrap()["items"][0]["trigger"],
            trigger
        );
        wire.as_object_mut().unwrap().remove("trigger");
        assert!(serde_json::from_value::<TaskDoc>(wire).is_err());
    }
}

/// Runs the OIDC device flow and caches the access and refresh tokens.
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

    let device = client::request_device_code(&http, &device_endpoint, client_id).await?;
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
    let body = loop {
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
            Some(_) => break body,
            None => match body.get("error").and_then(Value::as_str) {
                Some("authorization_pending") | Some("slow_down") => continue,
                Some(other) => bail!("the issuer refused the device flow: {other}"),
                None => bail!("the issuer returned no access token"),
            },
        }
    };

    let credentials = client::credentials_from_token(&body, base, client_id, &token_endpoint)?;
    client::store_credentials(&credentials)?;
    println!("logged in; credentials are cached in ~/.config/daimyoctl/credentials.json");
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
                    ("TRUST", |a: &AgentDoc| match a.trust {
                        daimyo_types::crd::AgentTrust::Private => "private".to_owned(),
                        daimyo_types::crd::AgentTrust::External => "external".to_owned(),
                    }),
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
        AgentsAction::Apply {
            org: action,
            agent,
            project,
            file,
        } => {
            let org = crate::resolve_org(action, org)?;
            let bytes = std::fs::read(&file)
                .with_context(|| format!("agent file {} could not be read", file.display()))?;
            let document: Value = serde_yaml::from_slice(&bytes)
                .context("agent file must contain one YAML or JSON object")?;
            let (agent, project, spec) = agent_apply_document(document, agent, project)?;
            let doc: Value = client
                .put(
                    &format!("/v1/orgs/{org}/projects/{project}/agents/{agent}"),
                    &spec,
                )
                .await?;
            print_json(&doc, format);
        }
        AgentsAction::Delete {
            org: action,
            agent,
            project,
        } => {
            let org = crate::resolve_org(action, org)?;
            let doc: Value = client
                .delete_json(&format!("/v1/orgs/{org}/projects/{project}/agents/{agent}"))
                .await?;
            print_json(&doc, format);
        }
    }
    Ok(ExitCode::SUCCESS)
}
fn agent_apply_document(
    document: Value,
    agent: Option<String>,
    project: Option<String>,
) -> Result<(String, String, Value)> {
    if !document.is_object() {
        bail!("agent file must contain an object");
    }
    let manifest = document.get("kind").is_some()
        || document.get("metadata").is_some()
        || document.get("apiVersion").is_some();
    if manifest {
        if document.get("kind").and_then(Value::as_str) != Some("Agent") {
            bail!("agent manifest must have kind Agent");
        }
        if document.get("apiVersion").and_then(Value::as_str) != Some("daimyo.shdr.ch/v1alpha1") {
            bail!("agent manifest must have apiVersion daimyo.shdr.ch/v1alpha1");
        }
    }
    let manifest_agent = document.pointer("/metadata/name").and_then(Value::as_str);
    if let (Some(explicit), Some(declared)) = (agent.as_deref(), manifest_agent)
        && explicit != declared
    {
        bail!("agent argument conflicts with metadata.name");
    }
    let agent = agent
        .or_else(|| manifest_agent.map(str::to_owned))
        .filter(|name| !name.is_empty())
        .context("the command needs an agent: pass its name or set metadata.name")?;
    let mut spec = if manifest {
        document
            .get("spec")
            .cloned()
            .context("agent manifest needs spec")?
    } else {
        document
    };
    let fields = spec
        .as_object_mut()
        .context("agent spec must be an object")?;
    let declared_project = fields
        .get("project")
        .map(|value| value.as_str().context("spec.project must be a string"))
        .transpose()?;
    if let (Some(explicit), Some(declared)) = (project.as_deref(), declared_project)
        && explicit != declared
    {
        bail!("--project conflicts with spec.project");
    }
    let project = project
        .or_else(|| declared_project.map(str::to_owned))
        .filter(|name| !name.is_empty())
        .context("the command needs a project: pass --project or set spec.project")?;
    fields.insert("project".to_owned(), json!(project));
    Ok((agent, project, spec))
}

/// Creates an API-managed project; acceptance does not imply reconciliation.
pub async fn projects(
    client: &Client,
    action: ProjectsAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        ProjectsAction::Create {
            org: action,
            name,
            description,
        } => {
            let org = crate::resolve_org(action, org)?;
            let mut body = json!({"name": name});
            if let Some(description) = description {
                body["description"] = json!(description);
            }
            let doc: Value = client
                .post(&format!("/v1/orgs/{org}/projects"), Some(&body))
                .await?;
            print_json(&doc, format);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// The outcome `daimyoctl run --rubric` asks for (§6.4).
pub struct RunOutcome {
    /// Rubric markdown, read from this file.
    pub rubric: std::path::PathBuf,
    /// Grader ref; absent means the org's built-in grader.
    pub grader: Option<String>,
    /// Attempts allowed; absent means the server default.
    pub max_iterations: Option<u32>,
}
/// Starts a task and, when asked, follows it to its terminal state. With
/// `--rubric`, the result is graded and the task iterates on the feedback
/// (§6.4).
#[allow(clippy::too_many_arguments)]
pub async fn run(
    client: &Client,
    target: &str,
    file: &std::path::Path,
    follow: bool,
    endpoint: Option<String>,
    idempotency_key: Option<String>,
    outcome: Option<RunOutcome>,
    format: Format,
) -> Result<ExitCode> {
    let (org, project, agent, operation) = parse_target(target)?;
    let input: Value = serde_json::from_str(
        &std::fs::read_to_string(file)
            .with_context(|| format!("the input file {} could not be read", file.display()))?,
    )
    .context("the input file is not valid JSON")?;
    let key = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());

    let mut body = json!({ "input": input, "endpoint": endpoint });
    if let Some(outcome) = outcome {
        let rubric = std::fs::read_to_string(&outcome.rubric).with_context(|| {
            format!(
                "the rubric file {} could not be read",
                outcome.rubric.display()
            )
        })?;
        body["outcome"] = json!({
            "rubric": rubric,
            "grader": outcome.grader,
            "maxIterations": outcome.max_iterations,
        });
    }
    let task: TaskDoc = client
        .post_with_key(
            &format!(
                "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{operation}/tasks"
            ),
            Some(&body),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<String>,
}

/// One pending session alarm returned by `/v1/sessions/{id}/alarms`.
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionAlarmDoc {
    id: String,
    session_id: String,
    due_at: String,
    message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload: Option<Value>,
    created_at: String,
}

/// Envelope returned by `GET /v1/sessions/{id}/alarms`.
#[derive(Debug, Deserialize, serde::Serialize)]
struct SessionAlarmListDoc {
    items: Vec<SessionAlarmDoc>,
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
/// Only `/close` closes the session. End of input and fatal errors leave it
/// open, whether this command created it or it came from `--session`: it
/// cools on its idle TTL like any other session.
///
/// Each line fills the input property `field`, else the one
/// [`chat_input_field`] picks from the operation's input schema.
pub async fn chat(
    client: &Client,
    target: &str,
    session: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    field: Option<String>,
    format: Format,
) -> Result<ExitCode> {
    chat_with_key(
        client,
        target,
        session,
        idle_ttl,
        max_lifetime,
        field,
        None,
        None,
        format,
    )
    .await
}

/// Like [`chat`], with optional `--key` and `--on-closed` for keyed sessions
/// (SPEC-0005 Stage 2).
#[allow(clippy::too_many_arguments)]
pub async fn chat_with_key(
    client: &Client,
    target: &str,
    session: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    field: Option<String>,
    key: Option<String>,
    on_closed: Option<String>,
    format: Format,
) -> Result<ExitCode> {
    chat_from_keyed(
        client,
        target,
        session,
        idle_ttl,
        max_lifetime,
        field,
        key,
        on_closed,
        format,
        tokio::io::stdin(),
    )
    .await
}

/// Runs [`chat`] with `reader` as its stdin, so tests script the REPL.
#[allow(clippy::too_many_arguments)]
pub async fn chat_from(
    client: &Client,
    target: &str,
    session: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    field: Option<String>,
    format: Format,
    reader: impl tokio::io::AsyncRead + Unpin,
) -> Result<ExitCode> {
    chat_from_keyed(
        client,
        target,
        session,
        idle_ttl,
        max_lifetime,
        field,
        None,
        None,
        format,
        reader,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn chat_from_keyed(
    client: &Client,
    target: &str,
    session: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    field: Option<String>,
    key: Option<String>,
    on_closed: Option<String>,
    format: Format,
    reader: impl tokio::io::AsyncRead + Unpin,
) -> Result<ExitCode> {
    let (org, project, agent, operation) = parse_target(target)?;
    let field = match field {
        Some(field) => field,
        None => {
            let schema = operation_input_schema(client, &org, &project, &agent, &operation)
                .await
                .unwrap_or_else(|error| {
                    eprintln!("the input schema of {target} could not be read: {error:#}");
                    None
                });
            chat_input_field(schema.as_ref())
        }
    };
    let session = match session {
        Some(session) => session,
        None => {
            let mut body = serde_json::Map::new();
            body.insert("operation".to_owned(), json!(operation));
            body.insert("idleTtl".to_owned(), json!(idle_ttl));
            body.insert("maxLifetime".to_owned(), json!(max_lifetime));
            if let Some(key) = key {
                body.insert("key".to_owned(), json!(key));
            }
            if let Some(on_closed) = on_closed {
                body.insert("onClosed".to_owned(), json!(on_closed));
            }
            let created: SessionDoc = client
                .post_with_key(
                    &format!("/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions"),
                    Some(&Value::Object(body)),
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

    match chat_loop(client, &session, &field, format, reader).await {
        Ok(ChatEnd::Quit) => Ok(ExitCode::SUCCESS),
        Ok(ChatEnd::Close) => {
            close_session(client, &session, format).await?;
            Ok(ExitCode::SUCCESS)
        }
        Ok(ChatEnd::Eof) => {
            if format == Format::Table {
                println!("session {session} is left open");
            }
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            eprintln!("session {session} is left open");
            Err(error)
        }
    }
}

/// How the chat REPL ended.
enum ChatEnd {
    /// `/quit`: leave the session hot.
    Quit,
    /// `/close`: close the session.
    Close,
    /// End of input: leave the session open.
    Eof,
}

/// Reads REPL lines from `reader` and sends each as a turn.
async fn chat_loop(
    client: &Client,
    session: &str,
    field: &str,
    format: Format,
    reader: impl tokio::io::AsyncRead + Unpin,
) -> Result<ChatEnd> {
    use futures::stream::{FuturesUnordered, StreamExt};
    use tokio::io::AsyncBufReadExt;
    let mut lines = tokio::io::BufReader::new(reader).lines();
    let mut streams = FuturesUnordered::new();
    let mut following = std::collections::HashSet::new();
    let mut eof = false;
    loop {
        if eof && streams.is_empty() {
            return Ok(ChatEnd::Eof);
        }
        tokio::select! {
            line = lines.next_line(), if !eof => {
                let Some(line) = line.context("stdin could not be read")? else {
                    eof = true;
                    continue;
                };
                let (text, interrupt) = match chat_line(&line) {
                    None => continue,
                    Some(ChatLine::Quit) => return Ok(ChatEnd::Quit),
                    Some(ChatLine::Close) => return Ok(ChatEnd::Close),
                    Some(ChatLine::Message(text)) => (text, false),
                    Some(ChatLine::Interrupt(text)) => (text, true),
                };
                let task = send_turn(client, session, field, &text, interrupt, format).await?;
                if following.insert(task.clone()) {
                    let client = client.clone();
                    streams.push(async move {
                        let path = format!("/v1/tasks/{task}/events");
                        let result = client.follow(&path, None, |_sequence, event_type, data| {
                            print_event(event_type, data, format);
                            client::task_frame_is_terminal(event_type, data)
                        }).await;
                        (task, result)
                    });
                }
            }
            Some((task, result)) = streams.next(), if !streams.is_empty() => {
                following.remove(&task);
                result?;
            }
        }
    }
}

/// Closes `session` and reports its final state.
async fn close_session(client: &Client, session: &str, format: Format) -> Result<()> {
    let closed: SessionDoc = client
        .post(&format!("/v1/sessions/{session}:close"), None)
        .await?;
    if format == Format::Table {
        println!("session {} is {}", closed.id, closed.state);
    }
    Ok(())
}

/// Reads `operation`'s input schema from the agent card (the stable
/// revision's compiled operations); `None` when the card lacks it.
async fn operation_input_schema(
    client: &Client,
    org: &str,
    project: &str,
    agent: &str,
    operation: &str,
) -> Result<Option<Value>> {
    let card: Value = client
        .get(&format!(
            "/a2a/{org}/{project}/{agent}/.well-known/agent-card.json"
        ))
        .await?;
    Ok(card_input_schema(&card, operation))
}

/// Finds `operation`'s input schema in an agent card, whose skill description
/// reads `Operation <name>. Input schema: <json>. Output schema: <json>.`.
pub fn card_input_schema(card: &Value, operation: &str) -> Option<Value> {
    let skill = card
        .get("skills")?
        .as_array()?
        .iter()
        .find(|skill| skill.get("id").and_then(Value::as_str) == Some(operation))?;
    let description = skill.get("description")?.as_str()?;
    let (_, rest) = description.split_once("Input schema: ")?;
    serde_json::Deserializer::from_str(rest)
        .into_iter::<Value>()
        .next()?
        .ok()
}

/// The input property a chat line fills: the single required string
/// property, else `prompt` when the schema has one, else `text`.
pub fn chat_input_field(schema: Option<&Value>) -> String {
    let Some(schema) = schema else {
        return "text".to_owned();
    };
    let properties = schema.get("properties").and_then(Value::as_object);
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|required| required.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    if let [only] = required.as_slice()
        && properties
            .and_then(|properties| properties.get(*only))
            .and_then(|property| property.get("type"))
            .and_then(Value::as_str)
            == Some("string")
    {
        return (*only).to_owned();
    }
    if properties.is_some_and(|properties| properties.contains_key("prompt")) {
        return "prompt".to_owned();
    }
    "text".to_owned()
}

/// Sends one session message and returns its task to follow.
async fn send_turn(
    client: &Client,
    session: &str,
    field: &str,
    text: &str,
    interrupt: bool,
    format: Format,
) -> Result<String> {
    let mut input = serde_json::Map::new();
    input.insert(field.to_owned(), Value::String(text.to_owned()));
    let turn: TurnDoc = client
        .post_with_key(
            &format!("/v1/sessions/{session}/messages"),
            Some(&json!({ "input": input, "interrupt": interrupt })),
            &ulid::Ulid::generate().to_string(),
        )
        .await?;
    if format == Format::Table {
        println!("turn {} task {}", turn.turn, turn.task.id);
    }
    Ok(turn.task.id)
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
            key,
            forked_from,
            limit,
        } => {
            let org = crate::resolve_org(action, org)?;
            let mut query = format!(
                "/v1/sessions?org={}&limit={limit}",
                url_encode_component(&org)
            );
            if let Some(agent) = agent {
                query.push_str(&format!("&agent={}", url_encode_component(&agent)));
            }
            if let Some(state) = state {
                query.push_str(&format!("&state={}", url_encode_component(&state)));
            }
            if let Some(key) = key {
                query.push_str(&format!("&key={}", url_encode_component(&key)));
            }
            if let Some(forked_from) = forked_from {
                query.push_str(&format!(
                    "&forkedFrom={}",
                    url_encode_component(&forked_from)
                ));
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
                    ("KEY", |s: &SessionDoc| {
                        s.key.clone().unwrap_or_else(|| "-".to_owned())
                    }),
                ],
                format,
            );
        }
        SessionsAction::Create {
            target,
            key,
            on_closed,
            endpoint,
            idle_ttl,
            max_lifetime,
            message,
            idempotency_key,
        } => {
            let (org, project, agent, operation) = parse_target(&target)?;
            let mut body = serde_json::Map::new();
            body.insert("operation".to_owned(), json!(operation));
            if let Some(endpoint) = endpoint {
                body.insert("endpoint".to_owned(), json!(endpoint));
            }
            if let Some(idle_ttl) = idle_ttl {
                body.insert("idleTtl".to_owned(), json!(idle_ttl));
            }
            if let Some(max_lifetime) = max_lifetime {
                body.insert("maxLifetime".to_owned(), json!(max_lifetime));
            }
            if let Some(key) = key {
                body.insert("key".to_owned(), json!(key));
            }
            if let Some(on_closed) = on_closed {
                body.insert("onClosed".to_owned(), json!(on_closed));
            }
            if let Some(raw_msg) = message {
                let parsed: Value =
                    serde_json::from_str(&raw_msg).context("--message is not valid JSON")?;
                body.insert("message".to_owned(), parsed);
            }
            let idem = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());
            let created: SessionDoc = client
                .post_with_key(
                    &format!("/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions"),
                    Some(&Value::Object(body)),
                    &idem,
                )
                .await?;
            if format == Format::Json {
                print_json(&created, format);
            } else {
                println!("session {} is {}", created.id, created.state);
            }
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
        SessionsAction::Fork {
            id,
            at_turn,
            message,
        } => {
            let mut body = serde_json::Map::new();
            if let Some(at_turn) = at_turn {
                body.insert("atTurn".to_owned(), serde_json::json!(at_turn));
            }
            if let Some(message) = message_input(message)? {
                body.insert("message".to_owned(), message);
            }
            let body = serde_json::Value::Object(body);
            let key = ulid::Ulid::generate().to_string();
            let session: SessionDoc = client
                .post_with_key(&format!("/v1/sessions/{id}:fork"), Some(&body), &key)
                .await?;
            if format == Format::Json {
                print_json(&session, format);
            } else {
                println!("forked {id} into {}", session.id);
            }
        }
        SessionsAction::Rewind {
            id,
            to_turn,
            restore,
            message,
        } => {
            let mut body = serde_json::Map::new();
            body.insert("toTurn".to_owned(), serde_json::json!(to_turn));
            body.insert("restore".to_owned(), serde_json::json!(restore));
            if let Some(message) = message_input(message)? {
                body.insert("message".to_owned(), message);
            }
            let body = serde_json::Value::Object(body);
            let key = ulid::Ulid::generate().to_string();
            let rewound: serde_json::Value = client
                .post_with_key(&format!("/v1/sessions/{id}:rewind"), Some(&body), &key)
                .await?;
            if format == Format::Json {
                print_json(&rewound, format);
            } else {
                println!("rewound {id} to turn {to_turn}");
            }
        }
        SessionsAction::Machine {
            id,
            probe,
            name,
            input,
        } => {
            if let Some(kind) = probe {
                let body = serde_json::json!({
                    "kind": kind,
                    "name": name,
                    "input": json_or_text(input.as_deref()),
                });
                let report: serde_json::Value = client
                    .post(&format!("/v1/sessions/{id}/machine/explain"), Some(&body))
                    .await?;
                if format == Format::Json {
                    print_json(&report, format);
                } else {
                    print!("{}", render_machine_explain(&report));
                }
            } else {
                let view: serde_json::Value =
                    client.get(&format!("/v1/sessions/{id}/machine")).await?;
                if format == Format::Json {
                    print_json(&view, format);
                } else {
                    print!("{}", render_machine(&view));
                }
            }
        }
        SessionsAction::Inbox {
            id,
            kind,
            name,
            input,
        } => {
            let body = serde_json::json!({
                "kind": kind,
                "name": name,
                "input": json_or_text(input.as_deref()),
            });
            let key = ulid::Ulid::generate().to_string();
            let delivered: serde_json::Value = client
                .post_with_key(&format!("/v1/sessions/{id}/inbox"), Some(&body), &key)
                .await?;
            if format == Format::Json {
                print_json(&delivered, format);
            } else {
                let item = &delivered["item"];
                println!(
                    "{} #{} {}{}",
                    item["id"].as_str().unwrap_or("?"),
                    item["seq"],
                    item["status"].as_str().unwrap_or("?"),
                    item["reason"]
                        .as_str()
                        .map(|r| format!(" ({r})"))
                        .unwrap_or_default(),
                );
                if let Some(task) = delivered["turn"]["task"]["id"].as_str() {
                    println!("turn {} started: task {task}", delivered["turn"]["turn"]);
                }
            }
        }
        SessionsAction::Alarms { action } => match action {
            SessionAlarmsAction::Ls { id } => {
                let list: SessionAlarmListDoc =
                    client.get(&format!("/v1/sessions/{id}/alarms")).await?;
                print(
                    &Page::from_items(list.items),
                    &[
                        ("ID", |a: &SessionAlarmDoc| a.id.clone()),
                        ("DUE", |a: &SessionAlarmDoc| a.due_at.clone()),
                        ("MESSAGE", |a: &SessionAlarmDoc| truncate(&a.message, 60)),
                    ],
                    format,
                );
            }
            SessionAlarmsAction::Set {
                id,
                message,
                delay_seconds,
                fire_at,
                payload,
            } => {
                if delay_seconds.is_none() && fire_at.is_none() {
                    bail!("pass either --delay-seconds or --fire-at");
                }
                let mut body = serde_json::Map::new();
                body.insert("message".to_owned(), json!(message));
                if let Some(delay) = delay_seconds {
                    body.insert("delaySeconds".to_owned(), json!(delay));
                }
                if let Some(fire_at) = fire_at {
                    body.insert("fireAt".to_owned(), json!(fire_at));
                }
                if let Some(raw_payload) = payload {
                    let parsed: Value = serde_json::from_str(&raw_payload)
                        .context("--payload is not valid JSON")?;
                    body.insert("payload".to_owned(), parsed);
                }
                let alarm: SessionAlarmDoc = client
                    .post(
                        &format!("/v1/sessions/{id}/alarms"),
                        Some(&Value::Object(body)),
                    )
                    .await?;
                if format == Format::Json {
                    print_json(&alarm, format);
                } else {
                    println!("alarm {} scheduled for {}", alarm.id, alarm.due_at);
                }
            }
            SessionAlarmsAction::Cancel { id, alarm_id } => {
                client
                    .delete(&format!("/v1/sessions/{id}/alarms/{alarm_id}"))
                    .await?;
                if format == Format::Json {
                    print_json(&json!({"id": alarm_id, "canceled": true}), format);
                } else {
                    println!("alarm {alarm_id} canceled");
                }
            }
        },
    }
    Ok(ExitCode::SUCCESS)
}

fn message_input(message: Option<String>) -> Result<Option<serde_json::Value>> {
    let Some(message) = message else {
        return Ok(None);
    };
    let input: serde_json::Value =
        serde_json::from_str(&message).context("--message is not JSON")?;
    Ok(Some(serde_json::json!({"input": input})))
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

/// Starts, reads, streams, cancels, applies or deletes workflows.
pub async fn workflows(
    client: &Client,
    action: WorkflowsAction,
    org: Option<&str>,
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
            let run: WorkflowRunDoc = client
                .post_with_key(
                    &format!("/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs"),
                    Some(&json!({ "input": input })),
                    &key,
                )
                .await?;
            if format == Format::Json {
                print_json(&run, format);
            } else {
                print(
                    &Page::from_items(vec![run]),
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
            let run: WorkflowRunDoc = client.get(&format!("/v1/workflow-runs/{id}")).await?;
            print_json(&run, format);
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
        WorkflowsAction::Watch { id } => {
            client
                .follow(
                    &format!("/v1/workflow-runs/{id}/events"),
                    None,
                    |_sequence, event_type, data| {
                        print_event(event_type, data, format);
                        client::workflow_frame_is_terminal(event_type, data)
                    },
                )
                .await?;
        }
        WorkflowsAction::Run {
            target,
            source,
            language,
            name,
            file,
        } => {
            let (org, project) = parse_org_project(&target)?;
            let source = std::fs::read_to_string(&source)
                .with_context(|| format!("the script {} could not be read", source.display()))?;
            let input = match file {
                Some(file) => {
                    serde_json::from_str(&std::fs::read_to_string(&file).with_context(|| {
                        format!("the input file {} could not be read", file.display())
                    })?)
                    .context("the input file is not valid JSON")?
                }
                None => Value::Object(Default::default()),
            };
            let run: WorkflowRunDoc = client
                .post(
                    &format!("/v1/orgs/{org}/projects/{project}/workflow-scripts:run"),
                    Some(&json!({
                        "source": source,
                        "language": language,
                        "name": name,
                        "input": input,
                    })),
                )
                .await?;
            print_json(&run, format);
        }
        WorkflowsAction::Save { target, run, name } => {
            let (org, project) = parse_org_project(&target)?;
            let saved: WorkflowRunDoc = client
                .post(
                    &format!("/v1/orgs/{org}/projects/{project}/workflow-scripts:save"),
                    Some(&json!({"workflowRunId": run, "name": name})),
                )
                .await?;
            print_json(&saved, format);
        }
        WorkflowsAction::Cancel { id } => {
            let run: WorkflowRunDoc = client
                .post(&format!("/v1/workflow-runs/{id}:cancel"), None)
                .await?;
            if format == Format::Json {
                print_json(&run, format);
            } else {
                println!("workflow run {} is {}", run.id, run.state);
            }
        }
        WorkflowsAction::Explain {
            id,
            signal_id,
            signal,
            event,
            subject,
            input,
        } => {
            let probe = explain_probe(signal_id, signal, event, subject, &input)?;
            let report: Value = client
                .post(&format!("/v1/workflow-runs/{id}/explain"), Some(&probe))
                .await?;
            if format == Format::Json {
                print_json(&report, format);
            } else {
                print!("{}", render_explain(&report));
            }
        }
        WorkflowsAction::Apply {
            org: action,
            workflow,
            project,
            file,
        } => {
            let org = crate::resolve_org(action, org)?;
            let bytes = std::fs::read(&file)
                .with_context(|| format!("workflow file {} could not be read", file.display()))?;
            let document: Value = serde_yaml::from_slice(&bytes)
                .context("workflow file must contain one YAML or JSON object")?;
            let (workflow, project, spec) = workflow_apply_document(document, workflow, project)?;
            let doc: Value = client
                .put(
                    &format!("/v1/orgs/{org}/projects/{project}/workflows/{workflow}"),
                    &spec,
                )
                .await?;
            print_json(&doc, format);
        }
        WorkflowsAction::Delete {
            org: action,
            workflow,
            project,
        } => {
            let org = crate::resolve_org(action, org)?;
            let doc: Value = client
                .delete_json(&format!(
                    "/v1/orgs/{org}/projects/{project}/workflows/{workflow}"
                ))
                .await?;
            print_json(&doc, format);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Extracts `(workflow, project, spec)` from a `Workflow` CR YAML/JSON or bare `WorkflowSpec`.
pub fn workflow_apply_document(
    document: Value,
    workflow: Option<String>,
    project: Option<String>,
) -> Result<(String, String, Value)> {
    if !document.is_object() {
        bail!("workflow file must contain an object");
    }
    let manifest = document.get("kind").is_some()
        || document.get("metadata").is_some()
        || document.get("apiVersion").is_some();
    if manifest {
        if document.get("kind").and_then(Value::as_str) != Some("Workflow") {
            bail!("workflow manifest must have kind Workflow");
        }
        if document.get("apiVersion").and_then(Value::as_str) != Some("daimyo.shdr.ch/v1alpha1") {
            bail!("workflow manifest must have apiVersion daimyo.shdr.ch/v1alpha1");
        }
    }
    let manifest_workflow = document.pointer("/metadata/name").and_then(Value::as_str);
    if let (Some(explicit), Some(declared)) = (workflow.as_deref(), manifest_workflow)
        && explicit != declared
    {
        bail!("workflow argument conflicts with metadata.name");
    }
    let workflow = workflow
        .or_else(|| manifest_workflow.map(str::to_owned))
        .filter(|name| !name.is_empty())
        .context("the command needs a workflow: pass its name or set metadata.name")?;
    let mut spec = if manifest {
        document
            .get("spec")
            .cloned()
            .context("workflow manifest needs spec")?
    } else {
        document
    };
    let fields = spec
        .as_object_mut()
        .context("workflow spec must be an object")?;
    let declared_project = fields
        .get("project")
        .map(|value| value.as_str().context("spec.project must be a string"))
        .transpose()?;
    if let (Some(explicit), Some(declared)) = (project.as_deref(), declared_project)
        && explicit != declared
    {
        bail!("--project conflicts with spec.project");
    }
    let project = project
        .or_else(|| declared_project.map(str::to_owned))
        .filter(|name| !name.is_empty())
        .context("the command needs a project: pass --project or set spec.project")?;
    fields.insert("project".to_owned(), json!(project));
    Ok((workflow, project, spec))
}

/// Applies, publishes or deletes API-managed `ConfigBundle`s.
pub async fn bundles(
    client: &Client,
    action: BundlesAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        BundlesAction::Apply {
            org: action,
            bundle,
            file,
        } => {
            let org = crate::resolve_org(action, org)?;
            let bytes = std::fs::read(&file)
                .with_context(|| format!("bundle file {} could not be read", file.display()))?;
            let document: Value = serde_yaml::from_slice(&bytes)
                .context("bundle file must contain one YAML or JSON object")?;
            let (bundle, body) = bundle_apply_document(document, bundle)?;
            let doc: Value = client
                .put(&format!("/v1/orgs/{org}/bundles/{bundle}"), &body)
                .await?;
            print_json(&doc, format);
        }
        BundlesAction::Publish {
            org: action,
            name,
            from_dir,
            prefix,
        } => {
            let org = crate::resolve_org(action, org)?;
            let files = collect_bundle_dir(&from_dir, prefix.as_deref())?;
            let body = json!({ "contents": { "files": files } });
            let doc: Value = client
                .put(&format!("/v1/orgs/{org}/bundles/{name}"), &body)
                .await?;
            if format == Format::Json {
                print_json(&doc, format);
            } else {
                let version = doc["version"].as_u64().unwrap_or(0);
                let suffix = if doc["unchanged"].as_bool() == Some(true) {
                    " (unchanged)"
                } else {
                    ""
                };
                println!("bundle {name} at version {version}{suffix}");
            }
        }
        BundlesAction::Delete {
            org: action,
            bundle,
        } => {
            let org = crate::resolve_org(action, org)?;
            let doc: Value = client
                .delete_json(&format!("/v1/orgs/{org}/bundles/{bundle}"))
                .await?;
            print_json(&doc, format);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Extracts `(bundle, body)` from a `ConfigBundle` CR YAML/JSON or bare spec/publish body.
pub fn bundle_apply_document(document: Value, bundle: Option<String>) -> Result<(String, Value)> {
    if !document.is_object() {
        bail!("bundle file must contain an object");
    }
    let manifest = document.get("kind").is_some()
        || document.get("metadata").is_some()
        || document.get("apiVersion").is_some();
    if manifest {
        if document.get("kind").and_then(Value::as_str) != Some("ConfigBundle") {
            bail!("bundle manifest must have kind ConfigBundle");
        }
        if document.get("apiVersion").and_then(Value::as_str) != Some("daimyo.shdr.ch/v1alpha1") {
            bail!("bundle manifest must have apiVersion daimyo.shdr.ch/v1alpha1");
        }
    }
    let manifest_bundle = document.pointer("/metadata/name").and_then(Value::as_str);
    if let (Some(explicit), Some(declared)) = (bundle.as_deref(), manifest_bundle)
        && explicit != declared
    {
        bail!("bundle argument conflicts with metadata.name");
    }
    let bundle = bundle
        .or_else(|| manifest_bundle.map(str::to_owned))
        .filter(|name| !name.is_empty())
        .context("the command needs a bundle name: pass its name or set metadata.name")?;
    let body = if manifest {
        document
            .get("spec")
            .cloned()
            .context("bundle manifest needs spec")?
    } else {
        document
    };
    if !body.is_object() {
        bail!("bundle spec must be an object");
    }
    Ok((bundle, body))
}

/// Recursively walks `dir` into a sorted map of `{ "<prefix>/<relpath>": "<utf8 text>" }`.
pub fn collect_bundle_dir(
    dir: &std::path::Path,
    prefix: Option<&str>,
) -> Result<std::collections::BTreeMap<String, String>> {
    if !dir.is_dir() {
        bail!(
            "bundle directory {} does not exist or is not a directory",
            dir.display()
        );
    }
    let clean_prefix = prefix
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty());
    let mut files = std::collections::BTreeMap::new();
    walk_bundle_dir(dir, dir, clean_prefix, &mut files)?;
    if files.is_empty() {
        bail!("bundle directory {} contains no files", dir.display());
    }
    Ok(files)
}

fn walk_bundle_dir(
    root: &std::path::Path,
    current: &std::path::Path,
    prefix: Option<&str>,
    out: &mut std::collections::BTreeMap<String, String>,
) -> Result<()> {
    let mut entries: Vec<_> = std::fs::read_dir(current)
        .with_context(|| format!("directory {} could not be read", current.display()))?
        .collect::<std::io::Result<Vec<_>>>()
        .with_context(|| format!("directory {} could not be read", current.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let file_type = entry
            .file_type()
            .with_context(|| format!("could not inspect {}", path.display()))?;
        if file_type.is_symlink() {
            bail!(
                "symlinks are not allowed in bundle directory: {}",
                path.display()
            );
        }
        if file_type.is_dir() {
            walk_bundle_dir(root, &path, prefix, out)?;
        } else if file_type.is_file() {
            let rel = path.strip_prefix(root).with_context(|| {
                format!("path {} escaped root {}", path.display(), root.display())
            })?;
            let rel_str = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            let key = match prefix {
                Some(prefix) => format!("{prefix}/{rel_str}"),
                None => rel_str,
            };
            let text = std::fs::read_to_string(&path)
                .with_context(|| format!("bundle file {} must be valid UTF-8", path.display()))?;
            out.insert(key, text);
        }
    }
    Ok(())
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
    /// What the approval parks: `workflow` or `tool` (§9.4).
    #[serde(default)]
    kind: String,
    /// The task whose tool call is parked; tool approvals only.
    #[serde(default)]
    task: Option<String>,
    /// The mcp grant whose tool is parked; absent for a harness built-in.
    #[serde(default)]
    server: Option<String>,
    /// The tool the parked call names; tool approvals only.
    #[serde(default)]
    tool: Option<String>,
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
    /// The note a tool approval's `deny` returned to the agent (§9.4).
    #[serde(default)]
    note: Option<String>,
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
                    ("KIND", |t: &ApprovalDoc| t.kind.clone()),
                    ("TOOL", |t: &ApprovalDoc| approval_target(t)),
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
            note,
        } => {
            // A tool approval takes no form values (§9.4); a workflow approval
            // validates whatever it is given against its form schema.
            let values = match values.as_deref() {
                Some(spec) => read_values(spec)?,
                None => json!({}),
            };
            let approval: ApprovalDoc = client
                .post(
                    &format!("/v1/approvals/{id}:resolve"),
                    Some(&json!({ "decision": decision, "values": values, "note": note })),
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

/// What an approval parks, as one listing column (§9.4, §11.4): the tool a
/// parked call names, or the workflow run and step a workflow approval waits
/// on. Empty for an approval that carries neither.
fn approval_target(approval: &ApprovalDoc) -> String {
    if let Some(tool) = &approval.tool {
        return match &approval.server {
            Some(server) => format!("{server}/{tool}"),
            None => tool.clone(),
        };
    }
    match (&approval.workflow_run_id, &approval.step_path) {
        (Some(run), Some(step)) => format!("{run}:{step}"),
        (Some(run), None) => run.clone(),
        _ => String::new(),
    }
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
    /// The image the sandbox's pod runs.
    #[serde(default)]
    image: String,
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
            image,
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
            if let Some(image) = image {
                body.insert("image".to_owned(), Value::String(image));
            }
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
            let (src_id, src_path) = split_sandbox_path(&src)?;
            let (dst_id, dst_path) = split_sandbox_path(&dst)?;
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

/// Splits `<id>:/workspace/path` into its sandbox id and the guest path
/// relative to `/workspace`, which is what the files and archive routes take.
///
/// Returns `(None, None)` when `spec` is a local path. A relative guest path
/// passes through; an absolute one outside `/workspace` is an error.
pub fn split_sandbox_path(spec: &str) -> Result<(Option<String>, Option<String>)> {
    let (id, path) = match spec.split_once(':') {
        Some((id, path)) => (id, path),
        None => return Ok((None, None)),
    };
    if id.is_empty() || id.contains('/') || path.is_empty() {
        return Ok((None, None));
    }
    let relative = if path == "/workspace" || path == "/workspace/" {
        ".".to_owned()
    } else if let Some(rest) = path.strip_prefix("/workspace/") {
        rest.trim_start_matches('/').to_owned()
    } else if path.starts_with('/') {
        bail!("the sandbox path {path} is outside /workspace; use <id>:/workspace/<path>");
    } else {
        path.to_owned()
    };
    Ok((Some(id.to_owned()), Some(relative)))
}

/// Percent-encodes a single URL path segment or query parameter value.
fn url_encode_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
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

/// The outcome of verifying an org's audit chain, as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct AuditVerifyDoc {
    /// Whether the linked chain verifies.
    pub ok: bool,
    /// Linked records checked.
    pub records: u64,
    /// Unlinked records awaiting the audit linker (not a failure).
    #[serde(default)]
    pub unlinked: u64,
    /// The first record that breaks the chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broken: Option<AuditBreakDoc>,
}

/// The first record that does not link to the one before it.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct AuditBreakDoc {
    /// Position in the org's chain; 0 is the org's first record.
    pub index: u64,
    /// The record's `audit.id`.
    pub id: i64,
    /// Why the record does not verify.
    pub reason: String,
}

/// Runs the `audit` subcommands; `verify` exits non-zero on a broken chain.
pub async fn audit(
    client: &Client,
    action: AuditAction,
    global_org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        AuditAction::Verify { org } => {
            let org = crate::resolve_org(org, global_org)?;
            let doc: AuditVerifyDoc = client.get(&format!("/v1/orgs/{org}/audit:verify")).await?;
            if format == Format::Json {
                print_json(&doc, format);
            } else if let Some(broken) = &doc.broken {
                println!(
                    "audit chain of {org} is broken at record {} (index {}): {}",
                    broken.id, broken.index, broken.reason
                );
            } else if doc.unlinked > 0 {
                println!(
                    "audit chain of {org} verifies ({} records, {} unlinked)",
                    doc.records, doc.unlinked
                );
            } else {
                println!("audit chain of {org} verifies ({} records)", doc.records);
            }
            Ok(if doc.ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
    }
}

/// Runs `daimyoctl attestations …`.
pub async fn attestations(
    client: &Client,
    action: AttestationsAction,
    global_org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        AttestationsAction::Revoke { id, org, reason } => {
            let org = crate::resolve_org(org, global_org)?;
            let body = serde_json::json!({ "reason": reason });
            let doc: serde_json::Value = client
                .post(
                    &format!("/v1/orgs/{org}/attestations/{id}:revoke"),
                    Some(&body),
                )
                .await
                .with_context(|| format!("attestation {id} of {org} could not be revoked"))?;
            if format == Format::Json {
                print_json(&doc, format);
            } else {
                println!("revoked attestation {id} of {org}");
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

/// Parses `<org>/<project>`.
fn parse_org_project(target: &str) -> Result<(String, String)> {
    let mut parts = target.split('/');
    let org = parts.next().context("the target has no org")?;
    let project = parts.next().context("the target has no project")?;
    if parts.next().is_some() {
        anyhow::bail!("the target {target:?} has more than org/project");
    }
    Ok((org.to_owned(), project.to_owned()))
}

/// One schedule as the API returns it.
#[derive(Debug, Deserialize, serde::Serialize)]
struct ScheduleDoc {
    /// `agent` or `workflow`.
    kind: String,
    /// The agent or workflow the schedule belongs to.
    owner: String,
    /// Schedule name.
    name: String,
    /// Definition source: `spec` or `resource`.
    source: String,
    /// The target project.
    project: String,
    /// The operation target, when applicable.
    target: Option<ScheduleTarget>,
    /// The cron expression.
    cron: String,
    /// Whether firing is suspended.
    paused: bool,
    /// When the schedule is next due.
    #[serde(rename = "nextFireAt")]
    next_fire_at: String,
}

#[derive(Debug, Deserialize, serde::Serialize)]
struct ScheduleTarget {
    agent: String,
    operation: String,
    endpoint: Option<String>,
}

fn schedule_target(row: &ScheduleDoc) -> String {
    row.target.as_ref().map_or_else(String::new, |target| {
        format!(
            "{}.{}@{}",
            target.agent,
            target.operation,
            target.endpoint.as_deref().unwrap_or("stable")
        )
    })
}

/// The schedule document `get` prints: the API's own document, with every
/// field the API returns, such as its project and timezone (§12.6).
fn find_schedule<'a>(items: &'a [Value], kind: &str, owner: &str, name: &str) -> Option<&'a Value> {
    items.iter().find(|row| {
        row.get("kind").and_then(Value::as_str) == Some(kind)
            && row.get("owner").and_then(Value::as_str) == Some(owner)
            && row.get("name").and_then(Value::as_str) == Some(name)
    })
}

/// Manages, lists, reads, pauses, resumes or runs schedules (§12.6).
pub async fn schedules(
    client: &Client,
    action: SchedulesAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    let patch = matches!(&action, SchedulesAction::Patch { .. });
    let verb = match &action {
        SchedulesAction::Ls { .. }
        | SchedulesAction::Get { .. }
        | SchedulesAction::Put { .. }
        | SchedulesAction::Patch { .. }
        | SchedulesAction::Delete { .. } => None,
        SchedulesAction::Pause { .. } => Some("pause"),
        SchedulesAction::Resume { .. } => Some("resume"),
        SchedulesAction::RunNow { .. } => Some("run-now"),
    };
    match action {
        SchedulesAction::Put {
            org: action,
            project,
            name,
            file,
        }
        | SchedulesAction::Patch {
            org: action,
            project,
            name,
            file,
        } => {
            let org = crate::resolve_org(action, org)?;
            let body: Value =
                serde_json::from_str(&std::fs::read_to_string(&file).with_context(|| {
                    format!("the schedule file {} could not be read", file.display())
                })?)
                .context("the schedule file is not valid JSON")?;
            if !body.is_object() {
                bail!("the schedule file must contain a JSON object");
            }
            let path = format!(
                "/v1/orgs/{}/projects/{}/schedules/{}",
                url_encode(&org),
                url_encode(&project),
                url_encode(&name)
            );
            let answer: Value = if patch {
                client.patch(&path, &body).await?
            } else {
                client.put(&path, &body).await?
            };
            print_json(&answer, format);
        }
        SchedulesAction::Delete {
            org: action,
            project,
            name,
        } => {
            let org = crate::resolve_org(action, org)?;
            client
                .delete(&format!(
                    "/v1/orgs/{}/projects/{}/schedules/{}",
                    url_encode(&org),
                    url_encode(&project),
                    url_encode(&name)
                ))
                .await?;
            print_json(&json!({ "deleted": name }), format);
        }
        SchedulesAction::Ls { org: action } => {
            let org = crate::resolve_org(action, org)?;
            let page: Page<ScheduleDoc> = client.get(&format!("/v1/orgs/{org}/schedules")).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("KIND", |row: &ScheduleDoc| row.kind.clone()),
                    ("OWNER", |row: &ScheduleDoc| row.owner.clone()),
                    ("NAME", |row: &ScheduleDoc| row.name.clone()),
                    ("SOURCE", |row: &ScheduleDoc| row.source.clone()),
                    ("PROJECT", |row: &ScheduleDoc| row.project.clone()),
                    ("TARGET", schedule_target),
                    ("CRON", |row: &ScheduleDoc| row.cron.clone()),
                    ("PAUSED", |row: &ScheduleDoc| row.paused.to_string()),
                    ("NEXT", |row: &ScheduleDoc| row.next_fire_at.clone()),
                ],
                format,
            );
        }
        SchedulesAction::Get {
            org: action,
            kind,
            owner,
            name,
        } => {
            let org = crate::resolve_org(action, org)?;
            let page: Page<Value> = client.get(&format!("/v1/orgs/{org}/schedules")).await?;
            let Some(found) = find_schedule(&page.items, &kind, &owner, &name) else {
                bail!("schedule {kind}/{owner}/{name} not found");
            };
            print_json(found, format);
        }
        SchedulesAction::Pause {
            org: action,
            kind,
            owner,
            name,
        }
        | SchedulesAction::Resume {
            org: action,
            kind,
            owner,
            name,
        }
        | SchedulesAction::RunNow {
            org: action,
            kind,
            owner,
            name,
        } => {
            let org = crate::resolve_org(action, org)?;
            let answer: Value = client
                .post(
                    &format!("/v1/orgs/{org}/schedules/{name}:{}", verb.expect("verb")),
                    Some(&json!({ "kind": kind, "owner": owner })),
                )
                .await?;
            print_json(&answer, format);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// One org file as the API lists it (§11c.2).
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileDoc {
    /// The object key.
    pub key: String,
    /// The owning principal.
    pub owner: String,
    /// The size, once the upload completed.
    #[serde(default)]
    pub size_bytes: Option<i64>,
    /// When the file expires.
    #[serde(default)]
    pub expires_at: Option<String>,
}

/// A presigned URL the files API returns.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresignedFile {
    key: String,
    url: String,
}
/// PUTs `bytes` to the presigned URL, then records their size (§11c.2).
///
/// The `:complete` suffix follows the encoded key directly: a slash before it
/// would make the key end in an empty segment, which the API refuses.
async fn upload_and_complete(
    client: &Client,
    bucket_http: &reqwest::Client,
    org: &str,
    presigned: &PresignedFile,
    bytes: Vec<u8>,
) -> Result<()> {
    let size = bytes.len();
    bucket_http
        .put(&presigned.url)
        .body(bytes)
        .send()
        .await
        .and_then(|response| response.error_for_status())
        .with_context(|| format!("uploading {}", presigned.key))?;
    client
        .post_empty(
            &format!(
                "/v1/orgs/{org}/files/{}:complete",
                url_encode(&presigned.key)
            ),
            Some(&json!({ "sizeBytes": size })),
        )
        .await
        .with_context(|| format!("completing {}", presigned.key))?;
    Ok(())
}

/// `daimyoctl files` — list, upload, download and delete org files (§11c.2).
///
/// Uploads and downloads go straight to the bucket through the presigned URL
/// the API returns; the API never proxies file bytes.
pub async fn files(
    client: &Client,
    action: FilesAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    // The presigned URLs are absolute and carry their own credential, so the
    // transfer uses a plain client: no bearer token, no API base URL.
    let bucket_http = reqwest::Client::new();
    match action {
        FilesAction::Ls {
            org: action_org,
            prefix,
            limit,
            cursor,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let mut query = format!(
                "/v1/orgs/{org}/files?prefix={}&limit={limit}",
                url_encode(&prefix)
            );
            if let Some(cursor) = cursor {
                query.push_str(&format!("&cursor={}", url_encode(&cursor)));
            }
            let page: Page<FileDoc> = client.get(&query).await?;
            print(
                &page,
                &[
                    ("KEY", |row: &FileDoc| row.key.clone()),
                    ("OWNER", |row: &FileDoc| row.owner.clone()),
                    ("SIZE", |row: &FileDoc| {
                        row.size_bytes
                            .map(|size| size.to_string())
                            .unwrap_or_else(|| "-".to_owned())
                    }),
                    ("EXPIRES", |row: &FileDoc| {
                        row.expires_at.clone().unwrap_or_else(|| "-".to_owned())
                    }),
                ],
                format,
            );
            if format == Format::Table
                && let Some(cursor) = &page.next_cursor
            {
                eprintln!("next cursor: {cursor}");
            }
        }
        FilesAction::Put {
            org: action_org,
            key,
            project,
            content_type,
            path,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let bytes = std::fs::read(&path).with_context(|| format!("reading {path}"))?;
            let size = bytes.len();
            let mut body = json!({ "sizeBytes": size });
            if let Some(key) = &key {
                body["key"] = json!(key);
            }
            if let Some(project) = &project {
                body["project"] = json!(project);
            }
            if let Some(content_type) = &content_type {
                body["contentType"] = json!(content_type);
            }
            let presigned: PresignedFile = client
                .post(&format!("/v1/orgs/{org}/files"), Some(&body))
                .await?;
            // The API has registered the row. If the bytes or the completion
            // fail, the row is removed again, so it never claims an object
            // that is not there (§11c.2).
            if let Err(error) =
                upload_and_complete(client, &bucket_http, &org, &presigned, bytes).await
            {
                return Err(match client
                    .delete(&format!(
                        "/v1/orgs/{org}/files/{}",
                        url_encode(&presigned.key)
                    ))
                    .await
                {
                    Ok(()) => error.context(format!(
                        "the registration of {} was removed",
                        presigned.key
                    )),
                    Err(cleanup) => error.context(format!(
                        "the registration of {} could not be removed ({cleanup:#}); remove it with `files rm`",
                        presigned.key
                    )),
                });
            }
            print_json(&json!({ "key": presigned.key, "sizeBytes": size }), format);
        }
        FilesAction::Get {
            org: action_org,
            out,
            key,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let presigned: PresignedFile = client
                .get(&format!("/v1/orgs/{org}/files/{}", url_encode(&key)))
                .await?;
            let bytes = bucket_http
                .get(&presigned.url)
                .send()
                .await
                .and_then(|response| response.error_for_status())
                .with_context(|| format!("downloading {key}"))?
                .bytes()
                .await
                .with_context(|| format!("reading {key}"))?;
            match out {
                Some(out) => {
                    std::fs::write(&out, &bytes).with_context(|| format!("writing {out}"))?;
                    print_json(
                        &json!({ "key": key, "out": out, "sizeBytes": bytes.len() }),
                        format,
                    );
                }
                None => {
                    use std::io::Write;
                    std::io::stdout()
                        .write_all(&bytes)
                        .context("writing stdout")?;
                }
            }
        }
        FilesAction::Rm {
            org: action_org,
            key,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            client
                .delete(&format!("/v1/orgs/{org}/files/{}", url_encode(&key)))
                .await?;
            print_json(&json!({ "deleted": key }), format);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// One memory document as the API returns it (§11c.3).
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The namespace it lives in.
    pub namespace: String,
    /// Whether this entry is a directory a `depth` listing folded.
    pub dir: bool,
    /// The newest version's number; `0` on a folded directory.
    pub version: i64,
    /// The newest version's content hash.
    #[serde(default)]
    pub sha256: Option<String>,
    /// The size in bytes: the document's, or a directory's total.
    pub size_bytes: i64,
    /// Whether the document is deleted.
    pub deleted: bool,
    /// The principal that wrote the newest version.
    #[serde(default)]
    pub author: Option<String>,
    /// The task that wrote it, when a task did.
    #[serde(default)]
    pub task_id: Option<String>,
    /// The session turn that wrote it, when a session did.
    #[serde(default)]
    pub session_id: Option<String>,
    /// When the newest version was written.
    pub updated_at: String,
    /// When the document first appeared.
    pub created_at: String,
}

/// A dream as the API returns it (§11c.3).
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DreamDoc {
    /// The dream's id.
    pub id: String,
    /// The store it dreams over.
    pub store: String,
    /// The namespace it consolidates: empty for the shared one,
    /// `users/<person>` for one person's.
    #[serde(default)]
    pub namespace: String,
    /// The dream's state: pending, running, candidate, applied, denied or
    /// failed.
    pub state: String,
    /// When the dream was started.
    pub created_at: String,
    /// The dreamer task, once one exists.
    #[serde(default)]
    pub task: Option<String>,
    /// Whether the candidate set applies as soon as the dreamer records it.
    #[serde(default)]
    pub auto_apply: bool,
    /// How many documents applying the candidate set wrote.
    #[serde(default)]
    pub applied: i64,
    /// Why the dream failed, when it did.
    #[serde(default)]
    pub error: Option<String>,
}

/// `daimyoctl memory` — list, read, write, restore and dream store memory
/// (§11c.3).
///
/// Documents are raw text; every write records a version and `restore`
/// records an old body as the new current version. A dream's candidate set
/// waits on an approval in the shared approvals table (§11c.3).
pub async fn memory(
    client: &Client,
    action: MemoryAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        MemoryAction::Ls {
            org: action_org,
            store,
            path,
            depth,
            limit,
            cursor,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let mut query = format!("org={org}&limit={limit}");
            if let Some(path) = &path {
                query.push_str(&format!("&path_prefix={}", url_encode(path)));
            }
            if let Some(depth) = depth {
                query.push_str(&format!("&depth={depth}"));
            }
            if let Some(cursor) = cursor {
                query.push_str(&format!("&cursor={}", url_encode(&cursor)));
            }
            let page: Page<MemoryDoc> = client
                .get(&format!("/v1/memory-stores/{store}/memories?{query}"))
                .await?;
            print(
                &page,
                &[
                    ("PATH", |row: &MemoryDoc| row.path.clone()),
                    ("VERSION", |row: &MemoryDoc| row.version.to_string()),
                    ("SIZE", |row: &MemoryDoc| row.size_bytes.to_string()),
                    ("DELETED", |row: &MemoryDoc| row.deleted.to_string()),
                    ("UPDATED", |row: &MemoryDoc| row.updated_at.clone()),
                ],
                format,
            );
            if format == Format::Table
                && let Some(cursor) = &page.next_cursor
            {
                eprintln!("next cursor: {cursor}");
            }
        }
        MemoryAction::Cat {
            org: action_org,
            store,
            path,
            version,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let mut query = format!("org={org}");
            if let Some(version) = version {
                query.push_str(&format!("&version={version}"));
            }
            let body = client
                .get_bytes(&format!(
                    "/v1/memory-stores/{store}/memories/{}?{query}",
                    url_encode(&path)
                ))
                .await?;
            use std::io::Write;
            std::io::stdout()
                .write_all(&body)
                .context("writing stdout")?;
        }
        MemoryAction::Edit {
            org: action_org,
            store,
            path,
            from,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let body = match &from {
                Some(file) if file != "-" => {
                    std::fs::read(file).with_context(|| format!("reading {file}"))?
                }
                _ => {
                    use std::io::Read;
                    let mut body = Vec::new();
                    std::io::stdin()
                        .read_to_end(&mut body)
                        .context("reading stdin")?;
                    body
                }
            };
            let doc: MemoryDoc = client
                .put_text(
                    &format!(
                        "/v1/memory-stores/{store}/memories/{}?org={org}",
                        url_encode(&path)
                    ),
                    body,
                )
                .await?;
            print_json(&doc, format);
        }
        MemoryAction::Log {
            org: action_org,
            store,
            path,
            limit,
            cursor,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let mut query = format!("org={org}&limit={limit}");
            if let Some(path) = &path {
                query.push_str(&format!("&path={}", url_encode(path)));
            }
            if let Some(cursor) = cursor {
                query.push_str(&format!("&cursor={}", url_encode(&cursor)));
            }
            let page: Page<MemoryDoc> = client
                .get(&format!("/v1/memory-stores/{store}/versions?{query}"))
                .await?;
            print(
                &page,
                &[
                    ("PATH", |row: &MemoryDoc| row.path.clone()),
                    ("VERSION", |row: &MemoryDoc| row.version.to_string()),
                    ("SIZE", |row: &MemoryDoc| row.size_bytes.to_string()),
                    ("DELETED", |row: &MemoryDoc| row.deleted.to_string()),
                    ("AUTHOR", |row: &MemoryDoc| {
                        row.author.clone().unwrap_or_else(|| "-".to_owned())
                    }),
                    ("UPDATED", |row: &MemoryDoc| row.updated_at.clone()),
                ],
                format,
            );
            if format == Format::Table
                && let Some(cursor) = &page.next_cursor
            {
                eprintln!("next cursor: {cursor}");
            }
        }
        MemoryAction::Restore {
            org: action_org,
            store,
            path,
            version,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let doc: MemoryDoc = client
                .post(
                    &format!("/v1/memory-stores/{store}/restore?org={org}"),
                    Some(&json!({ "path": path, "version": version })),
                )
                .await?;
            print_json(&doc, format);
        }
        MemoryAction::Dream {
            action:
                Some(crate::DreamAction::Approve {
                    org: decision_org,
                    dream,
                }),
            ..
        } => {
            let org = crate::resolve_org(decision_org, org)?;
            let doc: DreamDoc = client
                .post(
                    &format!("/v1/memory-dreams/{dream}:approve?org={org}"),
                    Some(&json!({})),
                )
                .await?;
            print_json(&doc, format);
        }
        MemoryAction::Dream {
            action:
                Some(crate::DreamAction::Deny {
                    org: decision_org,
                    dream,
                }),
            ..
        } => {
            let org = crate::resolve_org(decision_org, org)?;
            let doc: DreamDoc = client
                .post(
                    &format!("/v1/memory-dreams/{dream}:deny?org={org}"),
                    Some(&json!({})),
                )
                .await?;
            print_json(&doc, format);
        }
        MemoryAction::Dream {
            action: None,
            org: action_org,
            store,
            since,
            apply,
        } => {
            let Some(store) = store else {
                bail!("memory dream needs a store to dream over, or approve|deny with a dream id");
            };
            let org = crate::resolve_org(action_org, org)?;
            let mut body = json!({});
            if let Some(since) = &since {
                body["since"] = json!(since);
            }
            if apply {
                body["autoApply"] = json!(true);
            }
            let dream: DreamDoc = client
                .post(
                    &format!("/v1/memory-stores/{store}:dream?org={org}"),
                    Some(&body),
                )
                .await?;
            print_json(&dream, format);
        }
        MemoryAction::SplitUsers {
            org: action_org,
            apply,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let reports: serde_json::Value = client
                .post(
                    &format!("/v1/orgs/{org}/memory-stores:split-users"),
                    Some(&json!({ "apply": apply })),
                )
                .await?;
            print_json(&reports, format);
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// One swarm member returned by `/v1/swarms/{id}/members` or embedded in `SwarmDoc`.
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct SwarmMemberDoc {
    alias: String,
    session_id: String,
    agent: String,
    operation: String,
    revision: String,
    state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reply_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_budget_usd: Option<f64>,
    created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended_at: Option<String>,
}

/// One runtime swarm returned by `/v1/swarms/{id}` or `/v1/orgs/{org}/projects/{project}/swarms`.
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct SwarmDoc {
    id: String,
    org: String,
    project: String,
    owner: String,
    state: String,
    ttl: i64,
    expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    budget_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    member_turn_budget_usd: Option<f64>,
    settled_spend_usd: f64,
    reserved_spend_usd: f64,
    max_hops: u32,
    max_members: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_concurrent_sessions: Option<u32>,
    #[serde(default)]
    approvers: Vec<String>,
    #[serde(default)]
    metadata: Value,
    seq: i64,
    created_at: String,
    updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin_workflow_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    on_parent_close: Option<String>,
    #[serde(default)]
    members: Vec<SwarmMemberDoc>,
}

/// One durable swarm event returned by messages / recent events / SSE.
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct SwarmEventDoc {
    swarm_id: String,
    seq: i64,
    kind: String,
    actor: String,
    author_kind: String,
    author_principal: String,
    payload: Value,
    created_at: String,
}

/// One work item returned by `/v1/swarms/{id}/items`.
#[derive(Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct SwarmItemDoc {
    id: String,
    swarm_id: String,
    title: String,
    #[serde(default)]
    description: String,
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assignee: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease_expires_at: Option<String>,
    created_by: String,
    #[serde(default)]
    blocked_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dependency_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unsatisfied_by: Option<Vec<String>>,
    wake_on_unblock: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(default)]
    metadata: Value,
    version: i64,
    created_at: String,
    updated_at: String,
}

/// Parses `--member <agent>.<operation>[:<alias>][:warm]` into a JSON member spec.
pub fn parse_swarm_member_spec(raw: &str) -> Result<Value> {
    let mut parts = raw.split(':');
    let target = parts.next().unwrap_or("");
    let (agent, operation) = target
        .split_once('.')
        .filter(|(a, o)| !a.is_empty() && !o.is_empty())
        .with_context(|| {
            format!("--member {raw:?} must start with <agent>.<operation>[:<alias>][:warm]")
        })?;
    let mut alias: Option<String> = None;
    let mut warm = false;
    for part in parts {
        if part == "warm" {
            warm = true;
        } else if !part.is_empty() && alias.is_none() {
            alias = Some(part.to_owned());
        } else {
            bail!("unexpected segment {part:?} in --member {raw:?}");
        }
    }
    let mut obj = serde_json::Map::new();
    obj.insert("agent".to_owned(), json!(agent));
    obj.insert("operation".to_owned(), json!(operation));
    if let Some(alias) = alias {
        obj.insert("alias".to_owned(), json!(alias));
    }
    if warm {
        obj.insert("warm".to_owned(), json!(true));
    }
    Ok(Value::Object(obj))
}

fn truncate(text: &str, max_chars: usize) -> String {
    let single: String = text
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .collect();
    if single.chars().count() <= max_chars {
        return single;
    }
    let prefix: String = single.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{prefix}…")
}

fn print_swarm_event(ev: &SwarmEventDoc, format: Format) {
    if format == Format::Json {
        println!("{}", serde_json::to_string(ev).unwrap_or_default());
        return;
    }
    let detail = match ev.kind.as_str() {
        "swarm.message" => {
            let to = ev
                .payload
                .get("to")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .unwrap_or_default();
            let body = ev.payload.get("body").and_then(Value::as_str).unwrap_or("");
            format!("to=[{to}] {}", truncate(body, 120))
        }
        "swarm.state" if ev.payload.get("ownerRunId").is_some() => ev.payload.to_string(),
        "swarm.state" => {
            let state = ev
                .payload
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("?");
            let reason = ev.payload.get("reason").and_then(Value::as_str);
            match reason {
                Some(reason) => format!("state={state} reason={reason}"),
                None => format!("state={state}"),
            }
        }
        "swarm.member" => {
            let action = ev
                .payload
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or("?");
            let alias = ev
                .payload
                .get("alias")
                .and_then(Value::as_str)
                .unwrap_or("?");
            format!("{action} alias={alias}")
        }
        "swarm.item" => {
            let action = ev
                .payload
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or("?");
            let title = ev
                .payload
                .get("item")
                .and_then(|i| i.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("");
            format!("{action} {}", truncate(title, 80))
        }
        "swarm.idle" => "quiescent".to_owned(),
        _ => truncate(&ev.payload.to_string(), 120),
    };
    println!(
        "#{} {} [{} ({})] {}",
        ev.seq, ev.kind, ev.actor, ev.author_kind, detail
    );
}

/// Create, inspect, message, manage items on, and stream runtime swarms (SPEC-0005).
pub async fn swarms(
    client: &Client,
    action: SwarmsAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    match action {
        SwarmsAction::Create {
            org: action_org,
            project,
            file,
            key,
            on_closed,
            ttl,
            budget_usd,
            member_turn_budget_usd,
            max_hops,
            max_members,
            max_concurrent_sessions,
            approver,
            member,
            idempotency_key,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let mut body = match file {
                Some(path) => {
                    let text = std::fs::read_to_string(&path)
                        .with_context(|| format!("could not read {}", path.display()))?;
                    let parsed: Value = serde_yaml::from_str(&text)
                        .with_context(|| format!("{} is not valid JSON/YAML", path.display()))?;
                    match parsed {
                        Value::Object(map) => map,
                        _ => bail!("{} must contain a JSON/YAML object", path.display()),
                    }
                }
                None => serde_json::Map::new(),
            };
            if let Some(key) = key {
                body.insert("key".to_owned(), json!(key));
            }
            if let Some(on_closed) = on_closed {
                body.insert("onClosed".to_owned(), json!(on_closed));
            }
            if let Some(ttl) = ttl {
                body.insert("ttl".to_owned(), json!(ttl));
            }
            if let Some(budget) = budget_usd {
                body.insert("budgetUsd".to_owned(), json!(budget));
            }
            if let Some(turn_budget) = member_turn_budget_usd {
                body.insert("memberTurnBudgetUsd".to_owned(), json!(turn_budget));
            }
            if let Some(max_hops) = max_hops {
                body.insert("maxHops".to_owned(), json!(max_hops));
            }
            if let Some(max_members) = max_members {
                body.insert("maxMembers".to_owned(), json!(max_members));
            }
            if let Some(cap) = max_concurrent_sessions {
                body.insert("maxConcurrentSessions".to_owned(), json!(cap));
            }
            if !approver.is_empty() {
                body.insert("approvers".to_owned(), json!(approver));
            }
            if !member.is_empty() {
                let mut members = match body.remove("members") {
                    Some(Value::Array(existing)) => existing,
                    _ => Vec::new(),
                };
                for spec in member {
                    members.push(parse_swarm_member_spec(&spec)?);
                }
                body.insert("members".to_owned(), Value::Array(members));
            }
            let idem = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());
            let path = format!(
                "/v1/orgs/{}/projects/{}/swarms",
                url_encode_component(&org),
                url_encode_component(&project)
            );
            let created: SwarmDoc = client
                .post_with_key(&path, Some(&Value::Object(body)), &idem)
                .await?;
            if format == Format::Json {
                print_json(&created, format);
            } else {
                println!(
                    "swarm {} is {} ({} members)",
                    created.id,
                    created.state,
                    created.members.len()
                );
            }
        }
        SwarmsAction::Ls {
            org: action_org,
            project,
            state,
            key,
            limit,
        } => {
            let org = crate::resolve_org(action_org, org)?;
            let mut query = format!(
                "/v1/orgs/{}/projects/{}/swarms?limit={limit}",
                url_encode_component(&org),
                url_encode_component(&project)
            );
            if let Some(state) = state {
                query.push_str(&format!("&state={}", url_encode_component(&state)));
            }
            if let Some(key) = key {
                query.push_str(&format!("&key={}", url_encode_component(&key)));
            }
            let page: Page<SwarmDoc> = client.get(&query).await?;
            print(
                &Page::from_items(page.items),
                &[
                    ("ID", |s: &SwarmDoc| s.id.clone()),
                    ("STATE", |s: &SwarmDoc| s.state.clone()),
                    ("MEMBERS", |s: &SwarmDoc| s.members.len().to_string()),
                    ("SPEND", |s: &SwarmDoc| {
                        format!("${:.4}", s.settled_spend_usd)
                    }),
                    ("KEY", |s: &SwarmDoc| {
                        s.key.clone().unwrap_or_else(|| "-".to_owned())
                    }),
                ],
                format,
            );
        }
        SwarmsAction::Get { id } => {
            let swarm: SwarmDoc = client.get(&format!("/v1/swarms/{id}")).await?;
            print_json(&swarm, format);
        }
        SwarmsAction::Close { id } => {
            let closed: SwarmDoc = client.post(&format!("/v1/swarms/{id}:close"), None).await?;
            if format == Format::Json {
                print_json(&closed, format);
            } else {
                println!("swarm {} is {}", closed.id, closed.state);
            }
        }
        SwarmsAction::Members { id } => {
            let members: Vec<SwarmMemberDoc> =
                client.get(&format!("/v1/swarms/{id}/members")).await?;
            print(
                &Page::from_items(members),
                &[
                    ("ALIAS", |m: &SwarmMemberDoc| m.alias.clone()),
                    ("AGENT", |m: &SwarmMemberDoc| m.agent.clone()),
                    ("OPERATION", |m: &SwarmMemberDoc| m.operation.clone()),
                    ("STATE", |m: &SwarmMemberDoc| m.state.clone()),
                    ("SESSION", |m: &SwarmMemberDoc| m.session_id.clone()),
                ],
                format,
            );
        }
        SwarmsAction::AddMember {
            id,
            target,
            alias,
            endpoint,
            idle_ttl,
            turn_budget_usd,
            warm,
            reply_to,
            idempotency_key,
        } => {
            let (agent, operation) = target
                .split_once('.')
                .filter(|(a, o)| !a.is_empty() && !o.is_empty())
                .with_context(|| format!("target {target:?} must be <agent>.<operation>"))?;
            let mut body = serde_json::Map::new();
            body.insert("agent".to_owned(), json!(agent));
            body.insert("operation".to_owned(), json!(operation));
            if let Some(alias) = alias {
                body.insert("alias".to_owned(), json!(alias));
            }
            if let Some(endpoint) = endpoint {
                body.insert("endpoint".to_owned(), json!(endpoint));
            }
            if let Some(idle_ttl) = idle_ttl {
                body.insert("idleTtl".to_owned(), json!(idle_ttl));
            }
            if let Some(usd) = turn_budget_usd {
                body.insert("turnBudgetUsd".to_owned(), json!(usd));
            }
            if warm {
                body.insert("warm".to_owned(), json!(true));
            }
            if let Some(reply_to) = reply_to {
                body.insert("replyTo".to_owned(), json!(reply_to));
            }
            let idem = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());
            let member: SwarmMemberDoc = client
                .post_with_key(
                    &format!("/v1/swarms/{id}/members"),
                    Some(&Value::Object(body)),
                    &idem,
                )
                .await?;
            if format == Format::Json {
                print_json(&member, format);
            } else {
                println!(
                    "member {} ({}) added to {id} [{}]",
                    member.alias, member.session_id, member.state
                );
            }
        }
        SwarmsAction::RemoveMember { id, alias } => {
            let removed: SwarmMemberDoc = client
                .delete_json(&format!(
                    "/v1/swarms/{id}/members/{}",
                    url_encode_component(&alias)
                ))
                .await?;
            if format == Format::Json {
                print_json(&removed, format);
            } else {
                println!(
                    "member {} ({}) is {}",
                    removed.alias, removed.session_id, removed.state
                );
            }
        }
        SwarmsAction::Post {
            id,
            body,
            to,
            correlation_id,
            steer,
            idempotency_key,
        } => {
            let mut payload = serde_json::Map::new();
            payload.insert("to".to_owned(), json!(to));
            payload.insert("body".to_owned(), json!(body));
            if let Some(cid) = correlation_id {
                payload.insert("correlationId".to_owned(), json!(cid));
            }
            if steer {
                payload.insert("steer".to_owned(), json!(true));
            }
            let idem = idempotency_key.unwrap_or_else(|| ulid::Ulid::generate().to_string());
            let result: Value = client
                .post_with_key(
                    &format!("/v1/swarms/{id}/messages"),
                    Some(&Value::Object(payload)),
                    &idem,
                )
                .await?;
            if format == Format::Json {
                print_json(&result, format);
            } else {
                let seq = result.get("seq").and_then(Value::as_i64).unwrap_or(0);
                let deliveries = result
                    .get("deliveries")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                println!("posted message #{seq} ({deliveries} deliveries)");
            }
        }
        SwarmsAction::Messages {
            id,
            after,
            from,
            limit,
        } => {
            let mut query = format!("/v1/swarms/{id}/messages?limit={limit}");
            if let Some(after) = after {
                query.push_str(&format!("&after={after}"));
            }
            if let Some(from) = from {
                query.push_str(&format!("&from={}", url_encode_component(&from)));
            }
            let events: Vec<SwarmEventDoc> = client.get(&query).await?;
            if format == Format::Json {
                print_json(&events, format);
            } else if events.is_empty() {
                println!("(no results)");
            } else {
                for ev in &events {
                    print_swarm_event(ev, format);
                }
            }
        }
        SwarmsAction::Items {
            id,
            status,
            assignee,
        } => {
            let mut query = format!("/v1/swarms/{id}/items");
            let mut sep = '?';
            if let Some(status) = status {
                query.push_str(&format!("{sep}status={}", url_encode_component(&status)));
                sep = '&';
            }
            if let Some(assignee) = assignee {
                query.push_str(&format!(
                    "{sep}assignee={}",
                    url_encode_component(&assignee)
                ));
            }
            let items: Vec<SwarmItemDoc> = client.get(&query).await?;
            print(
                &Page::from_items(items),
                &[
                    ("ID", |i: &SwarmItemDoc| i.id.clone()),
                    ("STATUS", |i: &SwarmItemDoc| i.status.clone()),
                    ("DEPS", |i: &SwarmItemDoc| {
                        i.dependency_state.clone().unwrap_or_else(|| "-".into())
                    }),
                    ("VER", |i: &SwarmItemDoc| i.version.to_string()),
                    ("ASSIGNEE", |i: &SwarmItemDoc| {
                        i.assignee.clone().unwrap_or_else(|| "-".to_owned())
                    }),
                    ("TITLE", |i: &SwarmItemDoc| truncate(&i.title, 60)),
                ],
                format,
            );
        }
        SwarmsAction::ItemCreate {
            id,
            title,
            description,
            assignee,
            blocked_by,
            no_wake_on_unblock,
        } => {
            let mut body = serde_json::Map::new();
            body.insert("title".to_owned(), json!(title));
            if !description.is_empty() {
                body.insert("description".to_owned(), json!(description));
            }
            if let Some(assignee) = assignee {
                body.insert("assignee".to_owned(), json!(assignee));
            }
            if !blocked_by.is_empty() {
                body.insert("blockedBy".to_owned(), json!(blocked_by));
            }
            if no_wake_on_unblock {
                body.insert("wakeOnUnblock".to_owned(), json!(false));
            }
            let item: SwarmItemDoc = client
                .post(
                    &format!("/v1/swarms/{id}/items"),
                    Some(&Value::Object(body)),
                )
                .await?;
            if format == Format::Json {
                print_json(&item, format);
            } else {
                println!(
                    "item {} created ({}, v{})",
                    item.id, item.status, item.version
                );
            }
        }
        SwarmsAction::ItemUpdate {
            id,
            item_id,
            version,
            title,
            description,
            status,
            assignee,
            unassign,
            lease_ttl,
            result,
        } => {
            let mut body = serde_json::Map::new();
            body.insert("version".to_owned(), json!(version));
            if let Some(title) = title {
                body.insert("title".to_owned(), json!(title));
            }
            if let Some(description) = description {
                body.insert("description".to_owned(), json!(description));
            }
            if let Some(status) = status {
                body.insert("status".to_owned(), json!(status));
            }
            if unassign {
                body.insert("assignee".to_owned(), Value::Null);
            } else if let Some(assignee) = assignee {
                body.insert("assignee".to_owned(), json!(assignee));
            }
            if let Some(lease_ttl) = lease_ttl {
                body.insert("leaseTtl".to_owned(), json!(lease_ttl));
            }
            if let Some(raw_result) = result {
                let parsed: Value =
                    serde_json::from_str(&raw_result).context("--result is not valid JSON")?;
                body.insert("result".to_owned(), parsed);
            }
            let item: SwarmItemDoc = client
                .patch(
                    &format!("/v1/swarms/{id}/items/{item_id}"),
                    &Value::Object(body),
                )
                .await?;
            if format == Format::Json {
                print_json(&item, format);
            } else {
                println!(
                    "item {} updated ({}, v{})",
                    item.id, item.status, item.version
                );
            }
        }
        SwarmsAction::Events {
            id,
            after,
            limit,
            follow,
        } => {
            if follow {
                let path = format!("/v1/swarms/{id}/events");
                client
                    .follow(&path, after, |_seq, event_type, data| {
                        if let Ok(ev) = serde_json::from_value::<SwarmEventDoc>(data.clone()) {
                            print_swarm_event(&ev, format);
                        } else if format == Format::Json {
                            println!("{}", serde_json::to_string(data).unwrap_or_default());
                        } else {
                            println!("{event_type} {data}");
                        }
                        client::swarm_frame_is_terminal(event_type, data)
                    })
                    .await?;
            } else {
                let events: Vec<SwarmEventDoc> = client
                    .get(&format!("/v1/swarms/{id}/events/recent?limit={limit}"))
                    .await?;
                if format == Format::Json {
                    print_json(&events, format);
                } else if events.is_empty() {
                    println!("(no results)");
                } else {
                    for ev in &events {
                        print_swarm_event(ev, format);
                    }
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// The `workflows explain` request body from its flags.
fn explain_probe(
    signal_id: Option<String>,
    signal: Option<String>,
    event: Option<std::path::PathBuf>,
    subject: Option<String>,
    input: &str,
) -> anyhow::Result<Value> {
    if let Some(id) = signal_id {
        return Ok(json!({"kind": "signalId", "id": id}));
    }
    if let Some(name) = signal {
        let input: Value = serde_json::from_str(input).context("--input is not valid JSON")?;
        return Ok(json!({"kind": "signal", "name": name, "input": input}));
    }
    if let (Some(file), Some(subject)) = (event, subject) {
        let event: Value = serde_json::from_str(
            &std::fs::read_to_string(&file)
                .with_context(|| format!("the event file {} could not be read", file.display()))?,
        )
        .context("the event file is not valid JSON")?;
        return Ok(json!({"kind": "event", "subject": subject, "event": event}));
    }
    anyhow::bail!("give one of --signal-id, --signal or --event with --subject")
}

/// A human reading of an explain report: the summary, then each waiter's
/// verdict with its checks.
fn render_explain(report: &Value) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "run {} ({})\n{}",
        report["runId"].as_str().unwrap_or_default(),
        report["runState"].as_str().unwrap_or_default(),
        report["summary"].as_str().unwrap_or_default(),
    );
    if let Some(from) = report["followedFrom"].as_str() {
        let _ = writeln!(out, "(followed continuation from run {from})");
    }
    for check in report["delivery"].as_array().into_iter().flatten() {
        let _ = writeln!(out, "  {}", check_line(check));
    }
    for waiter in report["waiters"].as_array().into_iter().flatten() {
        let source = waiter["source"]
            .as_u64()
            .map(|s| format!(" source {s}"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "\n{} {}{source}: {}",
            waiter["kind"].as_str().unwrap_or_default(),
            waiter["stepPath"].as_str().unwrap_or_default(),
            waiter["verdict"].as_str().unwrap_or_default(),
        );
        for check in waiter["checks"].as_array().into_iter().flatten() {
            let _ = writeln!(out, "  {}", check_line(check));
        }
        if let Some(r) = waiter.get("wouldReturn").filter(|r| !r.is_null()) {
            let _ = writeln!(out, "  next check returns {r}");
        }
    }
    let blocked: Vec<String> = report["blockedOn"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|b| {
            format!(
                "{} {}",
                b["stepType"].as_str().unwrap_or_default(),
                b["stepPath"].as_str().unwrap_or_default()
            )
        })
        .collect();
    if !blocked.is_empty() {
        let _ = writeln!(out, "\nblocked on: {}", blocked.join(", "));
    }
    out
}

fn check_line(check: &Value) -> String {
    format!(
        "{} {:<8} {}",
        if check["passed"] == true {
            "✓"
        } else {
            "✗"
        },
        check["check"].as_str().unwrap_or_default(),
        check["detail"].as_str().unwrap_or_default()
    )
}

#[cfg(test)]
mod explain_tests {
    use super::*;

    #[test]
    fn probe_from_flags() {
        assert_eq!(
            explain_probe(Some("01S".into()), None, None, None, "null").unwrap(),
            json!({"kind":"signalId","id":"01S"})
        );
        assert_eq!(
            explain_probe(None, Some("go".into()), None, None, r#"{"rev":2}"#).unwrap(),
            json!({"kind":"signal","name":"go","input":{"rev":2}})
        );
        assert!(explain_probe(None, None, None, None, "null").is_err());
        assert!(explain_probe(None, Some("go".into()), None, None, "{bad").is_err());
    }

    #[test]
    fn render_lists_verdicts_and_failed_checks() {
        let report = json!({
            "runId":"r1","runState":"running","summary":"does not wake await `steps.wait`",
            "delivery":[{"check":"schema","passed":true,"detail":"valid"}],
            "waiters":[{"stepPath":"steps.wait","kind":"await","source":1,"verdict":"no_match",
                "checks":[{"check":"name","passed":true,"detail":"`go`"},
                          {"check":"filter","passed":false,"detail":"`x` is false"}]}],
            "blockedOn":[{"stepPath":"steps.wait","stepType":"await","startedAt":"2026-12-17T00:00:00Z"}]
        });
        let text = render_explain(&report);
        assert!(text.contains("await steps.wait source 1: no_match"));
        assert!(text.contains("✗ filter   `x` is false"));
        assert!(text.contains("blocked on: await steps.wait"));
    }
}

/// Parses `--input` as JSON, or sends it as a string.
fn json_or_text(input: Option<&str>) -> serde_json::Value {
    match input {
        None => serde_json::Value::Null,
        Some(raw) => {
            serde_json::from_str(raw).unwrap_or_else(|_| serde_json::Value::String(raw.to_owned()))
        }
    }
}

/// The text view of `GET /v1/sessions/{id}/machine`.
fn render_machine(view: &serde_json::Value) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "state {} ({}), visit {}, {} transitions{}",
        view["state"].as_str().unwrap_or("?"),
        view["status"].as_str().unwrap_or("?"),
        view["visit"],
        view["transitions"],
        if view["turnAttempt"]["retryAt"].is_string() {
            ", waiting to retry"
        } else if view["turnInFlight"].as_bool() == Some(true) {
            ", turn running"
        } else {
            ""
        },
    );
    if let Some(n) = view["turnAttempt"]["attempt"].as_u64() {
        let _ = writeln!(
            out,
            "attempt {n}{}",
            view["turnAttempt"]["retryAt"]
                .as_str()
                .map(|t| format!(", retry at {t}"))
                .unwrap_or_default()
        );
    }
    if let Some(failure) = view["failure"].as_str() {
        let _ = writeln!(out, "failed: {failure}");
    }
    let _ = writeln!(out, "data {}", view["data"]);
    let accepts: Vec<String> = view["accepts"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|a| {
            format!(
                "{}{}{}",
                a["kind"].as_str().unwrap_or("?"),
                a["name"]
                    .as_str()
                    .map(|n| format!(":{n}"))
                    .unwrap_or_default(),
                a["to"]
                    .as_str()
                    .map(|t| format!(" -> {t}"))
                    .unwrap_or_default(),
            )
        })
        .collect();
    let _ = writeln!(out, "accepts {}", accepts.join(", "));
    let pending = view["pending"].as_array().map_or(0, Vec::len);
    let _ = writeln!(out, "pending {pending}");
    for item in view["pending"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "  #{} {}{} from {} ({})",
            item["seq"],
            item["kind"].as_str().unwrap_or("?"),
            item["name"]
                .as_str()
                .map(|n| format!(":{n}"))
                .unwrap_or_default(),
            item["sender"].as_str().unwrap_or("-"),
            item["authorKind"].as_str().unwrap_or("?"),
        );
    }
    for timer in view["timers"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "timer {} ({}) due {}",
            timer["name"].as_str().unwrap_or("?"),
            timer["kind"].as_str().unwrap_or("?"),
            timer["dueAt"].as_str().unwrap_or("?"),
        );
    }
    for entry in view["journal"].as_array().into_iter().flatten().take(5) {
        let _ = writeln!(
            out,
            "decision {}: {} -> {}",
            entry["seq"],
            entry["from"].as_str().unwrap_or("?"),
            entry["to"].as_str().unwrap_or("?"),
        );
    }
    out
}

/// The text view of `POST /v1/sessions/{id}/machine/explain`.
fn render_machine_explain(report: &serde_json::Value) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let probe = &report["probe"];
    let _ = writeln!(
        out,
        "{}: {}{}",
        if report["wakes"].as_bool() == Some(true) {
            "wakes"
        } else {
            "does not wake"
        },
        probe["status"].as_str().unwrap_or("?"),
        probe["reason"]
            .as_str()
            .map(|r| format!(" ({r})"))
            .unwrap_or_default(),
    );
    let _ = writeln!(
        out,
        "{} -> {}",
        report["state"].as_str().unwrap_or("?"),
        report["finalState"].as_str().unwrap_or("?"),
    );
    for decision in report["decisions"].as_array().into_iter().flatten() {
        for entry in decision["trace"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {} {}: {}",
                entry["item"].as_str().unwrap_or("?"),
                entry["outcome"].as_str().unwrap_or("?"),
                entry["detail"].as_str().unwrap_or(""),
            );
        }
    }
    out
}

#[cfg(test)]
mod machine_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn machine_view_names_state_accepts_and_pending() {
        let text = render_machine(&json!({
            "state": "review", "status": "active", "visit": 2, "transitions": 5,
            "turnInFlight": true, "data": {"round": 2},
            "accepts": [{"kind": "signal", "name": "approved", "to": "merge"}, {"kind": "message"}],
            "pending": [{"seq": 9, "kind": "signal", "name": "later", "sender": "user:a", "authorKind": "user"}],
            "timers": [{"name": "@timeout", "kind": "timeout", "dueAt": "2026-12-17T10:00:00Z"}],
            "journal": [{"seq": 5, "from": "build", "to": "review"}],
        }));
        assert!(text.contains("state review (active), visit 2, 5 transitions, turn running"));
        assert!(text.contains("accepts signal:approved -> merge, message"));
        assert!(text.contains("#9 signal:later from user:a (user)"));
        assert!(text.contains("timer @timeout (timeout)"));
        assert!(text.contains("decision 5: build -> review"));
    }

    #[test]
    fn machine_view_distinguishes_backoff_from_running() {
        let view = render_machine(
            &json!({"turnInFlight":true,"turnAttempt":{"attempt":2,"retryAt":"2026-12-20T12:00:00Z"}}),
        );
        assert!(view.contains("waiting to retry"));
        assert!(view.contains("attempt 2, retry at 2026-12-20T12:00:00Z"));
    }

    #[test]
    fn explain_view_says_whether_the_probe_wakes() {
        let text = render_machine_explain(&json!({
            "state": "idle", "finalState": "idle", "wakes": false,
            "probe": {"status": "rejected", "reason": "state idle rejects messages"},
            "decisions": [{"trace": [{"item": "probe", "outcome": "rejected", "detail": "messages: reject"}]}],
        }));
        assert!(text.starts_with("does not wake: rejected (state idle rejects messages)"));
        assert!(text.contains("probe rejected: messages: reject"));
    }

    #[test]
    fn input_is_json_or_text() {
        assert_eq!(json_or_text(Some("{\"a\":1}")), json!({"a": 1}));
        assert_eq!(json_or_text(Some("hello there")), json!("hello there"));
        assert_eq!(json_or_text(None), serde_json::Value::Null);
    }
}

/// Reads a JSON argument, or stdin for `-`.
fn json_arg(raw: &str, what: &str) -> Result<Value> {
    let text = if raw == "-" {
        std::io::read_to_string(std::io::stdin()).context("stdin could not be read")?
    } else {
        raw.to_owned()
    };
    serde_json::from_str(&text).with_context(|| format!("{what} is not valid JSON"))
}

/// One `field:op:value` filter: the value is JSON when it parses, else text.
pub fn parse_filter(raw: &str) -> Result<Value> {
    let mut parts = raw.splitn(3, ':');
    let (Some(field), Some(op)) = (parts.next(), parts.next()) else {
        bail!("a filter is field:op:value, got {raw}");
    };
    if field.is_empty() {
        bail!("a filter names a field, got {raw}");
    }
    let value = parts
        .next()
        .map(|v| serde_json::from_str(v).unwrap_or_else(|_| Value::String(v.to_owned())))
        .unwrap_or(Value::Null);
    Ok(json!({"field": field, "op": op, "value": value}))
}

/// A `resource:fencingToken` fence; the resource may itself hold `:`.
pub fn parse_fence(raw: &str) -> Result<Value> {
    let Some((resource, token)) = raw.rsplit_once(':') else {
        bail!("a fence is resource:fencingToken, got {raw}");
    };
    let token: i64 = token
        .parse()
        .with_context(|| format!("the fencing token in {raw} is not an integer"))?;
    if resource.is_empty() {
        bail!("a fence names a resource, got {raw}");
    }
    Ok(json!({"resource": resource, "fencingToken": token}))
}

/// The body of `stores write`.
#[allow(clippy::too_many_arguments)]
pub fn state_write_body(
    op: Option<String>,
    data: Option<Value>,
    expected_version: Option<i64>,
    restore_version: Option<i64>,
    field: Option<String>,
    by: Option<i64>,
    min: Option<i64>,
    max: Option<i64>,
    request_id: Option<String>,
    ttl_secs: Option<u64>,
    fence: Option<Value>,
) -> Value {
    let mut body = serde_json::Map::new();
    let mut put = |k: &str, v: Option<Value>| {
        if let Some(v) = v {
            body.insert(k.to_owned(), v);
        }
    };
    put("op", op.map(Value::String));
    put("data", data);
    put("expectedVersion", expected_version.map(Value::from));
    put("restoreVersion", restore_version.map(Value::from));
    put("field", field.map(Value::String));
    put("by", by.map(Value::from));
    put("min", min.map(Value::from));
    put("max", max.map(Value::from));
    put("requestId", request_id.map(Value::String));
    put("ttlSecs", ttl_secs.map(Value::from));
    put("fence", fence);
    Value::Object(body)
}

/// Runs `daimyoctl stores` (#21-#23).
pub async fn stores(
    client: &Client,
    action: StoresAction,
    org: Option<&str>,
    format: Format,
) -> Result<ExitCode> {
    let store_path = |store: &str| format!("/v1/data-stores/{}", url_encode_component(store));
    let record_path = |store: &str, collection: &str, id: &str| {
        format!(
            "{}/records/{}/{}",
            store_path(store),
            url_encode_component(collection),
            url_encode_component(id)
        )
    };
    let answer: Value = match action {
        StoresAction::Ls {
            org: action,
            project,
        } => {
            let org = crate::resolve_org(action, org)?;
            client
                .get(&format!(
                    "/v1/data-stores?org={}&project={}",
                    url_encode_component(&org),
                    url_encode_component(&project)
                ))
                .await?
        }
        StoresAction::Get { store } => client.get(&store_path(&store)).await?,
        StoresAction::Read {
            store,
            collection,
            id,
        } => client.get(&record_path(&store, &collection, &id)).await?,
        StoresAction::Write {
            store,
            collection,
            id,
            op,
            data,
            expected_version,
            restore_version,
            field,
            by,
            min,
            max,
            request_id,
            ttl_secs,
            fence,
        } => {
            let data = data.map(|d| json_arg(&d, "--data")).transpose()?;
            let fence = fence.map(|f| parse_fence(&f)).transpose()?;
            let body = state_write_body(
                op,
                data,
                expected_version,
                restore_version,
                field,
                by,
                min,
                max,
                request_id,
                ttl_secs,
                fence,
            );
            client
                .put(&record_path(&store, &collection, &id), &body)
                .await?
        }
        StoresAction::History {
            store,
            collection,
            id,
        } => {
            client
                .get(&format!(
                    "{}/history",
                    record_path(&store, &collection, &id)
                ))
                .await?
        }
        StoresAction::Query {
            store,
            projection,
            filters,
            sort,
            desc,
            limit,
            cursor,
        } => {
            let filter = filters
                .iter()
                .map(|f| parse_filter(f))
                .collect::<Result<Vec<_>>>()?;
            let body = json!({"filter": filter, "sort": sort, "desc": desc,
                              "limit": limit, "cursor": cursor});
            client
                .post(
                    &format!(
                        "{}/projections/{}/query",
                        store_path(&store),
                        url_encode_component(&projection)
                    ),
                    Some(&body),
                )
                .await?
        }
        StoresAction::DocGet { store, doc } => {
            client
                .get(&format!(
                    "{}/docs/{}",
                    store_path(&store),
                    url_encode_component(&doc)
                ))
                .await?
        }
        StoresAction::DocPatch {
            store,
            doc,
            ops,
            read_version,
            on_stale,
            message,
        } => {
            let ops = json_arg(&ops, "--ops")?;
            if !ops.is_array() {
                bail!("--ops must be a JSON array of ops");
            }
            let body = json!({"ops": ops, "readVersion": read_version,
                              "onStale": on_stale, "message": message});
            client
                .post(
                    &format!(
                        "{}/docs/{}/patch",
                        store_path(&store),
                        url_encode_component(&doc)
                    ),
                    Some(&body),
                )
                .await?
        }
    };
    print_json(&answer, format);
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod store_tests {
    use super::*;

    #[test]
    fn filters_parse_json_values_and_fall_back_to_text() {
        assert_eq!(
            parse_filter("price:gte:20").unwrap(),
            json!({"field": "price", "op": "gte", "value": 20})
        );
        assert_eq!(
            parse_filter("vendor:eq:acme:west").unwrap(),
            json!({"field": "vendor", "op": "eq", "value": "acme:west"})
        );
        assert_eq!(
            parse_filter("vendor:exists").unwrap(),
            json!({"field": "vendor", "op": "exists", "value": null})
        );
        assert!(parse_filter("price").is_err());
        assert!(parse_filter(":eq:1").is_err());
        assert!(parse_fence("env:prod").is_err(), "the token is an integer");
        assert!(parse_fence(":3").is_err());
    }

    #[test]
    fn a_counter_write_sends_only_what_was_given() {
        let body = state_write_body(
            Some("dec".into()),
            None,
            None,
            None,
            Some("stock.left".into()),
            Some(2),
            Some(0),
            None,
            Some("r1".into()),
            None,
            Some(parse_fence("env:prod:42").unwrap()),
        );
        assert_eq!(
            body,
            json!({"op": "dec", "field": "stock.left", "by": 2, "min": 0, "requestId": "r1",
                   "fence": {"resource": "env:prod", "fencingToken": 42}})
        );
    }
}

#[cfg(test)]
mod workflow_documents {
    use super::*;
    #[test]
    fn apply_keeps_chain_release_policy() {
        let (_, _, spec) = workflow_apply_document(
            json!({"project":"demo","input":{"schema":{}},"steps":[
                {"id":"take","acquireLease":{"resource":"repo/main","releaseOn":"chain"}}
            ]}),
            Some("start".into()),
            None,
        )
        .unwrap();
        let spec = serde_json::from_value::<daimyo_types::crd::WorkflowSpec>(spec).unwrap();
        spec.validate().unwrap();
        assert_eq!(
            json!(spec)["steps"][0]["acquireLease"]["releaseOn"],
            "chain"
        );
    }
    #[test]
    fn apply_keeps_owned_swarm_expressions() {
        let swarm = json!({"wait":false,"onParentClose":"cancel","bootstrap":"input.pool"});
        let (_, _, spec) = workflow_apply_document(
            json!({"project":"demo","input":{"schema":{}},"steps":[{"id":"pool","swarm":swarm}]}),
            Some("start".into()),
            None,
        )
        .unwrap();
        assert_eq!(spec["steps"][0]["swarm"], swarm);
        serde_json::from_value::<daimyo_types::crd::WorkflowSpec>(spec)
            .unwrap()
            .validate()
            .unwrap();
    }
}
