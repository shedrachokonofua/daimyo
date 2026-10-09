//! The command implementations of `daimyoctl`.

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{self, Client};
use crate::output::{Format, Page, print, print_json};
use crate::{AgentsAction, RunsAction, SandboxAction};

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
    /// The owner: the run id or the principal `sub`.
    #[serde(default)]
    owner: String,
    /// When the sandbox expires.
    #[serde(default, rename = "expiresAt")]
    expires_at: Option<String>,
}

/// Creates, uses or deletes sandboxes (§14.4).
pub async fn sandbox(client: &Client, action: SandboxAction, format: Format) -> Result<ExitCode> {
    match action {
        SandboxAction::Create {
            org,
            class,
            ttl,
            label,
            idempotency_key,
        } => {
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
