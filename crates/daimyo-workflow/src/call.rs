//! Deterministic 0-LLM `call` step execution (`http` and `mcp` grants).
//!
//! Resolves the named grant on `WorkflowSpec.grants`, authenticates via
//! [`daimyo_broker::SecretStore`], enforces `http.pathPrefixes` / `mcp.tools`,
//! executes the HTTP or MCP JSON-RPC `tools/call` request directly via
//! `reqwest` (no pod, no LLM), and returns structured JSON for `steps.<id>.output`.

use std::borrow::Cow;
use std::time::Duration;

use CallFailure::{Ambiguous, Refused, Retryable};
use daimyo_broker::SecretStore;
use daimyo_expr::Scope;
use daimyo_identity::{CallTokenClaims, TaskTokenIssuer};
use daimyo_types::crd::{CallStep, GrantAuth, GrantSpec, HttpGrant, McpGrant, WorkflowSpec};
use daimyo_types::ids::{OrgName, ProjectName};
pub use daimyo_types::machine::CallFailure;
use daimyo_types::tool_policy::{ToolPolicy, glob_matches};
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde_json::{Value, json};
use url::Url;

use crate::graph;

/// Default timeout for a `call` step when neither `call.timeout` nor
/// `step.timeout` is set.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Upper bound on response bytes read from an upstream `call` step (2 MiB).
pub const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// Maximum error snippet length included in a failed step's error message.
const ERROR_SNIPPET_BYTES: usize = 512;

/// MCP Streamable HTTP protocol version header value.
const MCP_PROTOCOL_VERSION: &str = "2025-06-18";

/// Builds the default `reqwest::Client` for `call` steps, with automatic HTTP
/// redirects disabled so upstreams cannot redirect outside grant `baseUrl` /
/// `pathPrefixes` or leak injected credentials.
pub fn default_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("call step reqwest client builds")
}

/// Recorded input metadata and structured output of one completed `call` step.
#[derive(Clone, Debug, PartialEq)]
pub struct CallExecution {
    /// Non-sensitive summary recorded in `workflow_steps.input`.
    pub input: Value,
    /// Structured result stored in `workflow_steps.output`.
    pub output: Value,
}

/// Caller identity used to mint a short-lived purpose-bound `taskToken` for a
/// 0-LLM workflow or machine `call` step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallIdentity {
    /// Organization owning the workflow run or machine host.
    pub org: String,
    /// Project owning the workflow run or machine host.
    pub project: String,
    /// Subject prefix: `"workflow"`, `"swarm"`, or `"session"`.
    pub kind: &'static str,
    /// Workflow name (for workflow runs) or agent name (for machine hosts).
    pub caller: String,
    /// Bare workflow run id, swarm id, or session id.
    pub run: String,
    /// Optional swarm id when the call originates from a swarm or swarm member.
    pub swarm_id: Option<String>,
}

/// One call with every expression already evaluated: what a workflow
/// `call` step resolves to, and what a machine's `call` effect carries
/// (the machine evaluates its CEL when it decides, so the effect is the
/// whole request).
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedCall {
    /// Grant name.
    pub grant: String,
    /// HTTP method for an `http` grant (default `GET`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// Path (and query) under the `http` grant's base URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Request headers.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub headers: std::collections::BTreeMap<String, String>,
    /// HTTP body: a string is sent as text, anything else as JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    /// MCP tool for an `mcp` grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// MCP arguments (an object).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
}

/// Evaluates a `call` step's expressions against `scope`.
pub fn resolve(call: &CallStep, scope: &Scope, step_path: &str) -> Result<ResolvedCall, String> {
    let path = call
        .path
        .as_ref()
        .map(|expr| graph::eval_string(expr, scope, &format!("{step_path}.call.path")))
        .transpose()?;
    let headers = call
        .headers
        .iter()
        .map(|(name, expr)| {
            Ok((
                name.clone(),
                graph::eval_string(expr, scope, &format!("{step_path}.call.headers.{name}"))?,
            ))
        })
        .collect::<Result<_, String>>()?;
    let body = call
        .body
        .as_ref()
        .map(|expr| graph::eval_input(expr, scope, &format!("{step_path}.call.body")))
        .transpose()?;
    let arguments = call
        .arguments
        .as_ref()
        .map(|expr| graph::eval_input(expr, scope, &format!("{step_path}.call.arguments")))
        .transpose()?;
    Ok(ResolvedCall {
        grant: call.grant.clone(),
        method: call.method.clone(),
        path,
        headers,
        body,
        tool: call.tool.clone(),
        arguments,
    })
}

/// Executes one `call` step against its declared `http` or `mcp` grant.
#[allow(clippy::too_many_arguments)]
pub async fn execute(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    spec: &WorkflowSpec,
    call: &CallStep,
    step_timeout: Option<daimyo_types::crd::Duration>,
    scope: &Scope,
    step_path: &str,
) -> Result<CallExecution, String> {
    if !spec.grants.iter().any(|grant| grant.name == call.grant) {
        return Err(format!(
            "{step_path}.call references unknown grant {:?}",
            call.grant
        ));
    }
    let timeout = call
        .timeout
        .or(step_timeout)
        .map(|duration| duration.to_std())
        .unwrap_or(DEFAULT_CALL_TIMEOUT);
    let resolved = resolve(call, scope, step_path)?;
    execute_resolved(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        &spec.grants,
        &resolved,
        timeout,
        step_path,
    )
    .await
    .map_err(|error| error.to_string())
}

/// Executes one resolved call against its grant among `grants`: the
/// grant's path prefixes or tool allowlist and policies, its credential,
/// no redirects, a bounded response, `timeout`. Failures describe the
/// requested operation, even when obtaining its credential required I/O.
#[allow(clippy::too_many_arguments)]
pub async fn execute_resolved(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grants: &[GrantSpec],
    call: &ResolvedCall,
    timeout: Duration,
    step_path: &str,
) -> Result<CallExecution, CallFailure> {
    let grant = grants
        .iter()
        .find(|grant| grant.name == call.grant)
        .ok_or_else(|| {
            Refused(format!(
                "{step_path}.call references unknown grant {:?}",
                call.grant
            ))
        })?;
    match (&grant.http, &grant.mcp) {
        (Some(http_grant), None) => {
            execute_http(
                http,
                secrets,
                org_openbao_path,
                task_issuer,
                identity,
                http_grant,
                call,
                timeout,
                step_path,
            )
            .await
        }
        (None, Some(mcp_grant)) => {
            execute_mcp(
                http,
                secrets,
                org_openbao_path,
                task_issuer,
                identity,
                mcp_grant,
                call,
                timeout,
                step_path,
            )
            .await
        }
        _ => Err(Refused(format!(
            "{step_path}.call grant {:?} must declare exactly one of `http` or `mcp`",
            call.grant
        ))),
    }
}

fn is_json(content_type: &str) -> bool {
    let mime = content_type.split(';').next().unwrap_or_default().trim();
    mime == "application/json" || mime.ends_with("+json")
}

/// A client refusal is established by the status alone. Losing its error
/// page affects the diagnostic, not whether the write needs reconciliation.
async fn send(
    request: reqwest::RequestBuilder,
    description: &str,
) -> Result<(http::StatusCode, String, Vec<u8>), CallFailure> {
    let response = request.send().await.map_err(|err| {
        let local = err.is_builder();
        let message = format!("{description} failed: {}", err.without_url());
        if local {
            Refused(message)
        } else {
            Ambiguous(message)
        }
    })?;
    let status = response.status();
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let detail = match read_bounded_body(response).await {
        Ok(bytes) if status.is_success() => return Ok((status, content_type, bytes)),
        Ok(bytes) => {
            truncate_utf8(&String::from_utf8_lossy(&bytes), ERROR_SNIPPET_BYTES).to_owned()
        }
        Err(error) => error,
    };
    let message = format!(
        "{description} returned status {}: {detail}",
        status.as_u16()
    );
    Err(match status {
        http::StatusCode::REQUEST_TIMEOUT => Ambiguous(message),
        http::StatusCode::TOO_MANY_REQUESTS => Retryable(message),
        status if status.is_client_error() => Refused(message),
        _ => Ambiguous(message),
    })
}

/// Executes an `http` grant call step.
#[allow(clippy::too_many_arguments)]
async fn execute_http(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grant: &HttpGrant,
    call: &ResolvedCall,
    timeout: Duration,
    step_path: &str,
) -> Result<CallExecution, CallFailure> {
    let method_str = call.method.as_deref().unwrap_or("GET").trim();
    let method =
        reqwest::Method::from_bytes(method_str.to_ascii_uppercase().as_bytes()).map_err(|err| {
            Refused(format!(
                "{step_path}.call.method {method_str:?} is invalid: {err}"
            ))
        })?;

    let raw_path = call.path.clone().unwrap_or_else(|| "/".to_owned());
    let (normalized_path, query) =
        check_http_path(&raw_path, &grant.path_prefixes).map_err(Refused)?;
    let url =
        join_base_url(&grant.base_url, &normalized_path, query.as_deref()).map_err(Refused)?;

    let auth = resolve_auth(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        grant.auth.as_ref(),
        &call.grant,
        timeout,
    )
    .await
    .map_err(Retryable)?;
    let mut headers = build_headers(&call.headers, step_path, auth.as_ref()).map_err(Refused)?;
    if let Some((auth_name, auth_value)) = auth {
        headers.insert(auth_name, auth_value);
    }

    let mut request = http.request(method.clone(), url).timeout(timeout);
    if let Some(evaluated) = call.body.clone() {
        match evaluated {
            Value::String(text) => {
                if !headers.contains_key(CONTENT_TYPE) {
                    headers.insert(
                        CONTENT_TYPE,
                        HeaderValue::from_static("text/plain; charset=utf-8"),
                    );
                }
                request = request.body(text);
            }
            other => {
                let bytes = serde_json::to_vec(&other).map_err(|err| {
                    Refused(format!("{step_path}.call.body failed to serialize: {err}"))
                })?;
                if !headers.contains_key(CONTENT_TYPE) {
                    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                }
                request = request.body(bytes);
            }
        }
    }
    let (status, content_type, bytes) = send(
        request.headers(headers),
        &format!(
            "http call {method} {normalized_path} on grant {:?}",
            call.grant
        ),
    )
    .await?;

    let output = match serde_json::from_slice::<Value>(&bytes) {
        Ok(value) => value,
        Err(_) if !bytes.is_empty() && is_json(&content_type) => {
            return Err(Ambiguous(format!(
                "http call on grant {:?} returned invalid JSON",
                call.grant
            )));
        }
        Err(_) => json!({
            "status": status.as_u16(),
            "body": String::from_utf8_lossy(&bytes).into_owned(),
        }),
    };

    let recorded_path = match &query {
        Some(q) => format!("{normalized_path}?{q}"),
        None => normalized_path,
    };
    Ok(CallExecution {
        input: json!({
            "grant": call.grant,
            "method": method.as_str(),
            "path": recorded_path,
        }),
        output,
    })
}

/// Executes an `mcp` grant `tools/call` step.
#[allow(clippy::too_many_arguments)]
async fn execute_mcp(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grant: &McpGrant,
    call: &ResolvedCall,
    timeout: Duration,
    step_path: &str,
) -> Result<CallExecution, CallFailure> {
    let tool = call
        .tool
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            Refused(format!(
                "{step_path}.call requires a non-empty `tool` for mcp grant {:?}",
                call.grant
            ))
        })?;

    check_mcp_tool_allowed(grant, tool, &call.grant).map_err(Refused)?;

    let arguments = match call.arguments.clone() {
        Some(value) => {
            if !value.is_object() {
                return Err(Refused(format!(
                    "{step_path}.call.arguments evaluated to {value}, expected a JSON object"
                )));
            }
            value
        }
        None => Value::Object(Default::default()),
    };

    let auth = resolve_auth(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        grant.auth.as_ref(),
        &call.grant,
        timeout,
    )
    .await
    .map_err(Retryable)?;
    let mut headers = build_headers(&call.headers, step_path, auth.as_ref()).map_err(Refused)?;
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers
        .entry(ACCEPT)
        .or_insert_with(|| HeaderValue::from_static("application/json, text/event-stream"));
    headers
        .entry(HeaderName::from_static("mcp-protocol-version"))
        .or_insert_with(|| HeaderValue::from_static(MCP_PROTOCOL_VERSION));
    if let Some((auth_name, auth_value)) = auth {
        headers.insert(auth_name, auth_value);
    }

    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": tool,
            "arguments": arguments,
        }
    });

    let request = http
        .post(grant.url.clone())
        .timeout(timeout)
        .headers(headers)
        .json(&payload);
    let (_, content_type, bytes) = send(
        request,
        &format!("mcp tools/call {tool:?} on grant {:?}", call.grant),
    )
    .await?;

    let envelope = parse_mcp_response(&content_type, &bytes).ok_or_else(|| {
        Ambiguous(format!(
            "mcp tools/call {tool:?} on grant {:?} returned an unparseable response",
            call.grant
        ))
    })?;

    if let Some(err) = envelope.get("error").filter(|value| !value.is_null()) {
        return Err(Ambiguous(format!(
            "mcp tools/call {tool:?} on grant {:?} returned JSON-RPC error: {}",
            call.grant,
            truncate_utf8(&err.to_string(), ERROR_SNIPPET_BYTES)
        )));
    }

    let result = envelope.get("result").cloned().unwrap_or(envelope);
    if result.get("isError") == Some(&Value::Bool(true)) {
        let detail = result
            .pointer("/content/0/text")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| result.to_string());
        return Err(Ambiguous(format!(
            "mcp tool {tool:?} on grant {:?} returned isError=true: {}",
            call.grant,
            truncate_utf8(&detail, ERROR_SNIPPET_BYTES)
        )));
    }

    Ok(CallExecution {
        input: json!({
            "grant": call.grant,
            "tool": tool,
            "arguments": arguments,
        }),
        output: result,
    })
}

/// Checks `mcp_grant.tools` allowlist and deny policies for `tool`.
fn check_mcp_tool_allowed(grant: &McpGrant, tool: &str, grant_name: &str) -> Result<(), String> {
    let Some(entries) = &grant.tools else {
        return Ok(());
    };
    let matching: Vec<_> = entries
        .iter()
        .filter(|entry| glob_matches(entry.name(), tool))
        .collect();
    if matching.is_empty()
        || matching
            .iter()
            .any(|entry| entry.entry().policy == ToolPolicy::Deny)
    {
        return Err(format!(
            "mcp tool {tool:?} is not allowed by grant {grant_name:?}"
        ));
    }
    Ok(())
}

/// Validates that `tool` on `grant` is explicitly permitted for unattended
/// read-only execution (`policy: allow`, no `when`, explicit `readOnly: true`).
pub fn check_mcp_unattended_read(
    grant: &McpGrant,
    tool: &str,
    grant_name: &str,
) -> Result<(), String> {
    grant
        .is_unattended_read_tool(tool)
        .map_err(|reason| format!("mcp tool {grant_name}.{tool} refused: {reason}"))
}

/// Executes an approved unattended read (`ObservedReader::Http` GET/HEAD/OPTIONS
/// or `ObservedReader::Mcp` with explicit `readOnly: true` on the `McpGrant`).
#[allow(clippy::too_many_arguments)]
pub async fn execute_observed_read(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grants: &[GrantSpec],
    reader: &daimyo_types::trigger_source::ObservedReader,
    timeout: Duration,
    step_path: &str,
) -> Result<Value, CallFailure> {
    use daimyo_types::trigger_source::ObservedReader;
    let resolved = match reader {
        ObservedReader::Http {
            grant,
            method,
            path,
            headers,
        } => {
            let verb = method.as_deref().unwrap_or("GET").to_ascii_uppercase();
            if !matches!(verb.as_str(), "GET" | "HEAD" | "OPTIONS") {
                return Err(Refused(format!(
                    "{step_path}: observed HTTP read refuses method {verb}"
                )));
            }
            ResolvedCall {
                grant: grant.clone(),
                method: Some(verb),
                path: Some(path.clone()),
                headers: headers
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                body: None,
                tool: None,
                arguments: None,
            }
        }
        ObservedReader::Mcp {
            grant,
            tool,
            arguments,
        } => {
            let mcp = grants
                .iter()
                .find(|g| g.name == *grant)
                .and_then(|g| g.mcp.as_ref())
                .ok_or_else(|| {
                    Refused(format!(
                        "{step_path}: mcp grant {grant:?} not found or revoked"
                    ))
                })?;
            check_mcp_unattended_read(mcp, tool, grant).map_err(Refused)?;
            ResolvedCall {
                grant: grant.clone(),
                method: None,
                path: None,
                headers: Default::default(),
                body: None,
                tool: Some(tool.clone()),
                arguments: Some(Value::Object(arguments.clone())),
            }
        }
    };
    let exec = execute_resolved(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        grants,
        &resolved,
        timeout,
        step_path,
    )
    .await?;
    Ok(exec.output)
}

/// Resolves authentication headers for an outbound MCP event stream/poll request,
/// reusing the same secret/OAuth2/task-token authorization rules as `tools/call`.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_grant_auth(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    auth: Option<&GrantAuth>,
    grant_name: &str,
    timeout: Duration,
) -> Result<Option<(HeaderName, HeaderValue)>, String> {
    resolve_auth(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        auth,
        grant_name,
        timeout,
    )
    .await
}

/// Maximum timeout applied to an OAuth 2.0 `client_credentials` token request.
const OAUTH2_TOKEN_TIMEOUT: Duration = Duration::from_secs(15);

/// Resolves a grant's optional authentication into a sensitive HTTP header pair.
#[allow(clippy::too_many_arguments)]
async fn resolve_auth(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    auth: Option<&GrantAuth>,
    grant_name: &str,
    timeout: Duration,
) -> Result<Option<(HeaderName, HeaderValue)>, String> {
    let Some(auth) = auth else {
        return Ok(None);
    };
    match auth {
        GrantAuth::Secret {
            secret,
            header,
            prefix,
        } => {
            if let Some(org_prefix) = org_openbao_path {
                secret.check_in_org(org_prefix).map_err(|reason| {
                    format!("grant {grant_name:?} secret path is outside org scope: {reason}")
                })?;
            }
            let secret_val = secrets
                .read(&secret.path, &secret.key)
                .await
                .map_err(|_| format!("failed to read secret for grant {grant_name:?}"))?;
            let header_name = HeaderName::from_bytes(header.name.to_ascii_lowercase().as_bytes())
                .map_err(|_| {
                format!(
                    "grant {grant_name:?} auth header name {:?} is invalid",
                    header.name
                )
            })?;
            let formatted = match prefix.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
                Some(prefix) => format!("{prefix} {}", secret_val.expose()),
                None => secret_val.expose().to_owned(),
            };
            let mut header_value = HeaderValue::from_str(&formatted).map_err(|_| {
                format!("grant {grant_name:?} secret contains invalid HTTP header bytes")
            })?;
            header_value.set_sensitive(true);
            Ok(Some((header_name, header_value)))
        }
        GrantAuth::OAuth2ClientCredentials {
            token_url,
            client_id,
            client_secret,
            scope,
        } => {
            let client_id = client_id.trim();
            if client_id.is_empty() {
                return Err(format!(
                    "grant {grant_name:?} oauth2ClientCredentials requires a non-empty clientId"
                ));
            }
            if let Some(org_prefix) = org_openbao_path {
                client_secret.check_in_org(org_prefix).map_err(|reason| {
                    format!("grant {grant_name:?} secret path is outside org scope: {reason}")
                })?;
            }
            let secret_val = secrets
                .read(&client_secret.path, &client_secret.key)
                .await
                .map_err(|_| {
                    format!("failed to read OAuth2 client secret for grant {grant_name:?}")
                })?;

            let form_body = {
                let mut form = url::form_urlencoded::Serializer::new(String::new());
                form.append_pair("grant_type", "client_credentials");
                form.append_pair("client_id", client_id);
                form.append_pair("client_secret", secret_val.expose());
                if let Some(scope) = scope.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    form.append_pair("scope", scope);
                }
                form.finish()
            };

            let token_timeout = timeout.min(OAUTH2_TOKEN_TIMEOUT);
            let response = http
                .post(token_url.clone())
                .timeout(token_timeout)
                .header(
                    CONTENT_TYPE,
                    HeaderValue::from_static("application/x-www-form-urlencoded"),
                )
                .header(ACCEPT, HeaderValue::from_static("application/json"))
                .body(form_body)
                .send()
                .await
                .map_err(|err| {
                    format!("OAuth2 token request for grant {grant_name:?} failed: {err}")
                })?;

            let status = response.status();
            let bytes = read_bounded_body(response).await?;
            if !status.is_success() {
                return Err(format!(
                    "OAuth2 token exchange for grant {grant_name:?} returned status {}",
                    status.as_u16()
                ));
            }

            let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
                format!("OAuth2 token response for grant {grant_name:?} is not valid JSON")
            })?;
            let access_token = parsed
                .get("access_token")
                .and_then(Value::as_str)
                .filter(|token| !token.trim().is_empty())
                .ok_or_else(|| {
                    format!(
                        "OAuth2 token response for grant {grant_name:?} did not contain a non-empty access_token"
                    )
                })?;

            let mut header_value =
                HeaderValue::from_str(&format!("Bearer {access_token}")).map_err(|_| {
                    format!("OAuth2 access_token for grant {grant_name:?} contains invalid HTTP header bytes")
                })?;
            header_value.set_sensitive(true);
            Ok(Some((AUTHORIZATION, header_value)))
        }
        GrantAuth::TaskToken { audience } => {
            let audience = audience.trim();
            if audience.is_empty() {
                return Err(format!(
                    "grant {grant_name:?} taskToken requires a non-empty audience"
                ));
            }
            let issuer = task_issuer.ok_or_else(|| {
                format!(
                    "grant {grant_name:?} uses taskToken auth, but no task token issuer is configured"
                )
            })?;
            let id = identity.ok_or_else(|| {
                format!(
                    "grant {grant_name:?} uses taskToken auth, but caller identity is unavailable"
                )
            })?;
            let org: OrgName = id
                .org
                .parse()
                .map_err(|err| format!("invalid org {:?} for taskToken: {err}", id.org))?;
            let project: ProjectName = id
                .project
                .parse()
                .map_err(|err| format!("invalid project {:?} for taskToken: {err}", id.project))?;
            let ttl = chrono::Duration::from_std(timeout)
                .unwrap_or_else(|_| chrono::Duration::seconds(60))
                + chrono::Duration::seconds(60);
            let claims = CallTokenClaims {
                sub: format!(
                    "{}:{}/{}/{}/{}",
                    id.kind, id.org, id.project, id.caller, id.run
                ),
                org,
                project,
                caller: id.caller.clone(),
                run: id.run.clone(),
                aud: audience.to_owned(),
                exp: chrono::Utc::now() + ttl,
                swarm_id: id.swarm_id.clone(),
            };
            let token = issuer.issue_call_token(claims).await.map_err(|err| {
                format!("failed to mint taskToken for grant {grant_name:?}: {err}")
            })?;
            let mut header_value =
                HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
                    format!(
                        "minted taskToken for grant {grant_name:?} contains invalid HTTP header bytes"
                    )
                })?;
            header_value.set_sensitive(true);
            Ok(Some((AUTHORIZATION, header_value)))
        }
        GrantAuth::Gitlab {} => Err(format!(
            "grant {grant_name:?} uses auth unsupported by workflow call steps (only `secret`, `oauth2ClientCredentials`, `taskToken`, or unauthenticated grants are supported)"
        )),
    }
}

/// Builds the call's request headers, refusing any attempt to override the
/// grant's authentication header.
fn build_headers(
    headers: &std::collections::BTreeMap<String, String>,
    step_path: &str,
    auth: Option<&(HeaderName, HeaderValue)>,
) -> Result<HeaderMap, String> {
    let mut map = HeaderMap::new();
    for (name, expr) in headers {
        let header_name = HeaderName::from_bytes(name.to_ascii_lowercase().as_bytes())
            .map_err(|_| format!("{step_path}.call.headers.{name:?} is not a valid header name"))?;
        if let Some((auth_name, _)) = auth
            && header_name == *auth_name
        {
            return Err(format!(
                "{step_path}.call.headers cannot override grant auth header {name:?}"
            ));
        }
        let value_str = expr;
        let header_value = HeaderValue::from_str(value_str).map_err(|_| {
            format!("{step_path}.call.headers.{name:?} evaluated to an invalid header value")
        })?;
        map.insert(header_name, header_value);
    }
    Ok(map)
}

/// Validates and normalizes `path_and_query` and checks it against `path_prefixes`
/// using segment-boundary prefix matching (matching `daimyo-sidecar`'s `PathRule::Http`).
pub fn check_http_path(
    path_and_query: &str,
    path_prefixes: &[String],
) -> Result<(String, Option<String>), String> {
    if path_and_query.is_empty()
        || !path_and_query.starts_with('/')
        || path_and_query.starts_with("//")
        || path_and_query
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '#')
    {
        return Err(format!(
            "call path {path_and_query:?} must be a relative path starting with a single '/'"
        ));
    }
    let (raw_path, query) = match path_and_query.split_once('?') {
        Some((path, query)) => (path, Some(query.to_owned())),
        None => (path_and_query, None),
    };
    let normalized = normalize_path(raw_path).ok_or_else(|| {
        format!("call path {path_and_query:?} contains a disallowed parent traversal segment")
    })?;
    if path_prefixes.is_empty()
        || !path_prefixes
            .iter()
            .any(|allowed| within_prefix(&normalized, allowed))
    {
        return Err(format!(
            "call path {normalized:?} is outside the grant's allowed pathPrefixes"
        ));
    }
    Ok((normalized, query))
}

/// Joins a normalized relative path (and optional query) onto `base_url`,
/// preserving any base path prefix on `base_url` (e.g. `/api/v4`) as well as
/// percent-encoded path segments (e.g. `seven30%2Fbrink`).
pub fn join_base_url(
    base_url: &Url,
    normalized_path: &str,
    query: Option<&str>,
) -> Result<Url, String> {
    let mut url = base_url.clone();
    let base_path = url.path().trim_end_matches('/');
    let full_path = format!("{base_path}{normalized_path}");
    url.set_path(&full_path);
    url.set_query(query);
    Ok(url)
}

/// Normalizes a path starting with `/`: drops empty and `.` segments, rejects
/// any segment whose percent-decoded form contains `..` across `/` or `\`, and
/// preserves original percent-encoding and trailing `/`.
fn normalize_path(path: &str) -> Option<String> {
    if !path.starts_with('/') {
        return None;
    }
    let mut normalized = String::with_capacity(path.len());
    for segment in path.split('/').filter(|segment| !segment.is_empty()) {
        let decoded = percent_decode(segment);
        if decoded.split(['/', '\\']).any(|part| part == "..") {
            return None;
        }
        if decoded == "." {
            continue;
        }
        normalized.push('/');
        normalized.push_str(segment);
    }
    if normalized.is_empty() || path.ends_with('/') {
        normalized.push('/');
    }
    Some(normalized)
}

/// Percent-decodes `segment`; malformed escapes are left as-is.
fn percent_decode(segment: &str) -> Cow<'_, str> {
    if !segment.contains('%') {
        return Cow::Borrowed(segment);
    }
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = (bytes[index] == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escaped {
            Some(byte) => {
                decoded.push(byte);
                index += 3;
            }
            None => {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
    }
    Cow::Owned(String::from_utf8_lossy(&decoded).into_owned())
}

/// Whether `path` equals `prefix` or lies beneath it on a segment boundary
/// (so `/allowed` permits `/allowed/x` but not `/allowedX`).
fn within_prefix(path: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    prefix.is_empty()
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Reads a response body up to [`MAX_RESPONSE_BYTES`].
async fn read_bounded_body(mut response: reqwest::Response) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| format!("failed reading response body: {err}"))?
    {
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(format!(
                "call response exceeded the {MAX_RESPONSE_BYTES}-byte limit"
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Parses an MCP Streamable HTTP response, supporting both `application/json`
/// and `text/event-stream` (`data:` SSE messages).
fn parse_mcp_response(content_type: &str, bytes: &[u8]) -> Option<Value> {
    if !content_type.contains("text/event-stream")
        && let Ok(val) = serde_json::from_slice::<Value>(bytes)
    {
        return Some(val);
    }
    let text = std::str::from_utf8(bytes).ok()?;
    let mut last_json = None;
    let mut data_buf = String::new();
    for line in text.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            if !data_buf.is_empty() {
                if let Ok(val) = serde_json::from_str::<Value>(&data_buf) {
                    if val.get("result").is_some() || val.get("error").is_some() {
                        return Some(val);
                    }
                    last_json = Some(val);
                }
                data_buf.clear();
            }
        } else if let Some(rest) = line.strip_prefix("data:") {
            if !data_buf.is_empty() {
                data_buf.push('\n');
            }
            data_buf.push_str(rest.trim_start());
        }
    }
    if !data_buf.is_empty()
        && let Ok(val) = serde_json::from_str::<Value>(&data_buf)
    {
        return Some(val);
    }
    last_json
}

/// Truncates `text` to at most `max_bytes` on a UTF-8 character boundary.
fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_broker::StaticSecrets;
    use daimyo_types::crd::{GrantSpec, HeaderRef, SecretRef};
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn unreadable_body_preserves_refusals_and_leaves_other_outcomes_ambiguous() {
        let server = MockServer::start().await;
        let client = default_http_client();
        for code in [200, 400, 408, 409, 422, 429, 503] {
            let route = format!("/{code}");
            Mock::given(method("POST"))
                .and(path(&route))
                .respond_with(ResponseTemplate::new(code).set_body_bytes(vec![
                    b'x';
                    MAX_RESPONSE_BYTES
                        + 1
                ]))
                .expect(1)
                .mount(&server)
                .await;
            let failure = send(client.post(format!("{}{route}", server.uri())), "write")
                .await
                .unwrap_err();
            assert!(
                failure
                    .to_string()
                    .contains(&format!("status {code}: call response exceeded")),
                "{failure}"
            );
            assert!(
                match code {
                    400 | 409 | 422 => matches!(failure, Refused(_)),
                    429 => matches!(failure, Retryable(_)),
                    _ => matches!(failure, Ambiguous(_)),
                },
                "{code}: {failure:?}"
            );
        }
    }

    #[tokio::test]
    async fn token_exchange_failures_are_retryable_before_http_and_mcp_dispatch() {
        let server = MockServer::start().await;
        let secrets = StaticSecrets::new().insert("orgs/test/api", "key", "private");
        let client = default_http_client();
        for code in [403, 429, 503] {
            let path_name = format!("/token/{code}");
            Mock::given(method("POST"))
                .and(path(&path_name))
                .respond_with(ResponseTemplate::new(code))
                .expect(2)
                .mount(&server)
                .await;
            let auth = json!({"oauth2ClientCredentials":{
                "clientId":"agent", "clientSecret":{"path":"orgs/test/api", "key":"key"},
                "tokenUrl":format!("{}{path_name}", server.uri())
            }});
            let grants: Vec<GrantSpec> = serde_json::from_value(json!([
                {"name":"api","http":{"baseUrl":server.uri(),"pathPrefixes":["/write"],"auth":auth}},
                {"name":"tools","mcp":{"url":server.uri(),"auth":auth}}
            ])).unwrap();
            for request in [
                json!({"grant":"api","method":"POST","path":"/write"}),
                json!({"grant":"tools","tool":"write"}),
            ] {
                let failure = execute_resolved(
                    &client,
                    &secrets,
                    Some("orgs/test"),
                    None,
                    None,
                    &grants,
                    &serde_json::from_value(request).unwrap(),
                    DEFAULT_CALL_TIMEOUT,
                    "machine",
                )
                .await
                .unwrap_err();
                assert!(matches!(failure, Retryable(_)), "{failure:?}");
            }
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 6);
    }

    #[tokio::test]
    async fn resolved_call_classifies_status_without_consulting_error_text() {
        let server = MockServer::start().await;
        let grant: GrantSpec = serde_json::from_value(json!({
            "name": "api", "http": {"baseUrl":server.uri(), "pathPrefixes":["/v1"]}
        }))
        .unwrap();
        let client = default_http_client();
        let secrets = StaticSecrets::new();
        let mut request = ResolvedCall {
            grant: "api".into(),
            method: Some("POST".into()),
            ..Default::default()
        };
        for code in [
            400, 401, 403, 404, 405, 406, 408, 409, 410, 411, 412, 413, 414, 415, 422, 429, 451,
            500, 502, 503,
        ] {
            let url = format!("/v1/{code}");
            Mock::given(method("POST"))
                .and(path(&url))
                .respond_with(
                    ResponseTemplate::new(code).set_body_string("returned status 400: timeout 503"),
                )
                .expect(1)
                .mount(&server)
                .await;
            request.path = Some(url);
            let error = execute_resolved(
                &client,
                &secrets,
                None,
                None,
                None,
                std::slice::from_ref(&grant),
                &request,
                DEFAULT_CALL_TIMEOUT,
                "test",
            )
            .await
            .unwrap_err();
            assert!(
                match code {
                    408 | 500..=599 => matches!(error, Ambiguous(_)),
                    429 => matches!(error, Retryable(_)),
                    _ => matches!(error, Refused(_)),
                },
                "{code}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn unreadable_success_is_ambiguous_for_http_and_mcp() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{", "application/json"))
            .expect(2)
            .mount(&server)
            .await;
        let grants: Vec<GrantSpec> = serde_json::from_value(json!([
            {"name":"api","http":{"baseUrl":server.uri(),"pathPrefixes":["/v1"]}},
            {"name":"tools","mcp":{"url":server.uri()}}
        ]))
        .unwrap();
        for request in [
            json!({"grant":"api","method":"POST","path":"/v1"}),
            json!({"grant":"tools","tool":"write"}),
        ] {
            let error = execute_resolved(
                &default_http_client(),
                &StaticSecrets::new(),
                None,
                None,
                None,
                &grants,
                &serde_json::from_value(request).unwrap(),
                DEFAULT_CALL_TIMEOUT,
                "test",
            )
            .await
            .unwrap_err();
            assert!(matches!(error, Ambiguous(_)), "{error:?}");
        }
    }

    #[tokio::test]
    async fn resolved_call_rejects_invalid_grants_headers_and_tool_policy_before_dispatch() {
        let server = MockServer::start().await;
        let grants: Vec<GrantSpec> = serde_json::from_value(json!([
            {"name":"api","http":{"baseUrl":server.uri(),"pathPrefixes":["/v1"]}},
            {"name":"tools","mcp":{"url":server.uri(),"tools":["read"]}}
        ]))
        .unwrap();
        for request in [
            json!({"grant":"missing"}),
            json!({"grant":"api","path":"/outside"}),
            json!({"grant":"api","method":"bad method","path":"/v1"}),
            json!({"grant":"api","headers":{"bad header":"x"},"path":"/v1"}),
            json!({"grant":"tools","tool":"write"}),
        ] {
            let error = execute_resolved(
                &default_http_client(),
                &StaticSecrets::new(),
                None,
                None,
                None,
                &grants,
                &serde_json::from_value(request).unwrap(),
                DEFAULT_CALL_TIMEOUT,
                "test",
            )
            .await
            .unwrap_err();
            assert!(matches!(error, Refused(_)), "{error:?}");
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[test]
    fn path_prefix_enforcement_blocks_traversal_and_partial_segments() {
        let prefixes = vec!["/projects/seven30%2Fbrink/issues".to_owned()];

        let (norm, query) =
            check_http_path("/projects/seven30%2Fbrink/issues?state=opened", &prefixes).unwrap();
        assert_eq!(norm, "/projects/seven30%2Fbrink/issues");
        assert_eq!(query.as_deref(), Some("state=opened"));

        let (norm, _) =
            check_http_path("/projects/seven30%2Fbrink/issues/42/notes", &prefixes).unwrap();
        assert_eq!(norm, "/projects/seven30%2Fbrink/issues/42/notes");

        // Segment boundary enforcement.
        assert!(check_http_path("/projects/seven30%2Fbrink/issues_evil", &prefixes).is_err());
        // Path traversal enforcement (plain and percent-encoded).
        assert!(check_http_path("/projects/seven30%2Fbrink/issues/../members", &prefixes).is_err());
        assert!(
            check_http_path("/projects/seven30%2Fbrink/issues/%2e%2e/members", &prefixes).is_err()
        );
        // Scheme/authority smuggling.
        assert!(
            check_http_path("//evil.example/projects/seven30%2Fbrink/issues", &prefixes).is_err()
        );
        assert!(check_http_path("https://evil.example/issues", &prefixes).is_err());
        // Empty pathPrefixes fails closed.
        assert!(check_http_path("/anything", &[]).is_err());
    }

    #[test]
    fn join_base_url_preserves_base_path_and_percent_encoding() {
        let base = Url::parse("https://gitlab.example/api/v4").unwrap();
        let joined = join_base_url(
            &base,
            "/projects/seven30%2Fbrink/issues",
            Some("state=opened"),
        )
        .unwrap();
        assert_eq!(
            joined.as_str(),
            "https://gitlab.example/api/v4/projects/seven30%2Fbrink/issues?state=opened"
        );
    }

    #[tokio::test]
    async fn http_call_step_executes_with_secret_auth_and_parses_json_and_text() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v4/projects/seven30%2Fbrink/issues"))
            .and(query_param("dry_run", "false"))
            .and(header("authorization", "Bearer glpat-secret-value"))
            .and(header("x-trace", "trace-123"))
            .and(body_json(
                json!({"title": "Alert: HighCPU", "description": "\\/close"}),
            ))
            .respond_with(
                ResponseTemplate::new(201)
                    .set_body_json(json!({"iid": 77, "url": "https://gitlab.example/issues/77"})),
            )
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v4/projects/seven30%2Fbrink/issues/health"))
            .respond_with(ResponseTemplate::new(200).set_body_string("ok-plain-text"))
            .mount(&server)
            .await;

        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "grants": [{
                "name": "gitlab",
                "http": {
                    "baseUrl": format!("{}/api/v4", server.uri()),
                    "pathPrefixes": ["/projects/seven30%2Fbrink/issues"],
                    "auth": {
                        "secret": {
                            "secret": {"path": "orgs/seven30/gitlab", "key": "token"},
                            "header": {"name": "Authorization"},
                            "prefix": "Bearer"
                        }
                    }
                }
            }],
            "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
        }))
        .unwrap();

        let secrets =
            StaticSecrets::new().insert("orgs/seven30/gitlab", "token", "glpat-secret-value");
        let client = default_http_client();
        let scope = Scope::new().with_input(json!({
            "alert": "HighCPU",
            "body": "/close",
            "trace": "trace-123"
        }));

        // JSON POST response
        let post_call = CallStep {
            grant: "gitlab".to_owned(),
            method: Some("POST".to_owned()),
            path: Some("\"/projects/seven30%2Fbrink/issues?dry_run=false\"".to_owned()),
            headers: [("X-Trace".to_owned(), "input.trace".to_owned())]
                .into_iter()
                .collect(),
            body: Some(
                "{\"title\": \"Alert: \" + input.alert, \"description\": sanitize_markdown(input.body)}"
                    .to_owned(),
            ),
            tool: None,
            arguments: None,
            timeout: Some(daimyo_types::crd::Duration::from_secs(10)),
        };
        let res = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &post_call,
            None,
            &scope,
            "steps.file_issue",
        )
        .await
        .expect("JSON HTTP call succeeds");
        assert_eq!(res.output["iid"], 77);
        assert!(
            !res.input.to_string().contains("glpat-secret-value"),
            "secrets must never appear in recorded step input"
        );

        // Plain-text GET response wraps as {"status", "body"}
        let text_call = CallStep {
            grant: "gitlab".to_owned(),
            method: None,
            path: Some("\"/projects/seven30%2Fbrink/issues/health\"".to_owned()),
            headers: Default::default(),
            body: None,
            tool: None,
            arguments: None,
            timeout: None,
        };
        let res = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &text_call,
            None,
            &scope,
            "steps.health",
        )
        .await
        .expect("plain-text HTTP call succeeds");
        assert_eq!(res.output, json!({"status": 200, "body": "ok-plain-text"}));

        // Forbidden path prefix is rejected before any HTTP call
        let bad_path = CallStep {
            grant: "gitlab".to_owned(),
            method: Some("GET".to_owned()),
            path: Some("\"/projects/other/members\"".to_owned()),
            headers: Default::default(),
            body: None,
            tool: None,
            arguments: None,
            timeout: None,
        };
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &bad_path,
            None,
            &scope,
            "steps.forbidden",
        )
        .await
        .expect_err("forbidden path must be refused");
        assert!(err.contains("pathPrefixes"), "{err}");

        // Attempt to override grant auth header is refused
        let spoof_auth = CallStep {
            grant: "gitlab".to_owned(),
            method: Some("GET".to_owned()),
            path: Some("\"/projects/seven30%2Fbrink/issues/health\"".to_owned()),
            headers: [("authorization".to_owned(), "\"Bearer evil\"".to_owned())]
                .into_iter()
                .collect(),
            body: None,
            tool: None,
            arguments: None,
            timeout: None,
        };
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &spoof_auth,
            None,
            &scope,
            "steps.spoof",
        )
        .await
        .expect_err("overriding auth header must be refused");
        assert!(err.contains("override"), "{err}");
    }

    #[tokio::test]
    async fn mcp_call_step_executes_tools_call_over_json_and_sse() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/mcp"))
            .and(header("x-api-key", "mcp-secret-token"))
            .and(body_json(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "clickstack_search",
                    "arguments": {"service": "checkout", "limit": 5}
                }
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "content": [{"type": "text", "text": "found 2 errors"}],
                    "structuredContent": {"count": 2},
                    "isError": false
                }
            })))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/mcp-sse"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"sse-ok\"}]}}\n\n",
                "text/event-stream",
            ))
            .mount(&server)
            .await;

        let spec = WorkflowSpec {
            signals: Default::default(),
            project: "inquest".parse().unwrap(),
            input: daimyo_types::crd::WorkflowInput {
                schema: json!({"type": "object"}).into(),
            },
            triggers: Vec::new(),
            schedules: Vec::new(),
            timeout: None,
            grants: vec![
                GrantSpec {
                    name: "clickstack".to_owned(),
                    model: None,
                    git: None,
                    http: None,
                    mcp: Some(McpGrant {
                        optional: false,
                        on_demand: false,
                        url: Url::parse(&format!("{}/mcp", server.uri())).unwrap(),
                        auth: Some(GrantAuth::Secret {
                            secret: SecretRef {
                                path: "orgs/seven30/clickstack".to_owned(),
                                key: "token".to_owned(),
                            },
                            header: HeaderRef {
                                name: "X-Api-Key".to_owned(),
                            },
                            prefix: None,
                        }),
                        tools: Some(vec!["clickstack_*".into()]),
                        files: None,
                        events: None,
                    }),
                    s3: None,
                    tunnel: None,
                    kubernetes: None,
                },
                GrantSpec {
                    name: "sse_mcp".to_owned(),
                    model: None,
                    git: None,
                    http: None,
                    mcp: Some(McpGrant {
                        optional: false,
                        on_demand: false,
                        url: Url::parse(&format!("{}/mcp-sse", server.uri())).unwrap(),
                        auth: None,
                        tools: None,
                        files: None,
                        events: None,
                    }),
                    s3: None,
                    tunnel: None,
                    kubernetes: None,
                },
            ],
            steps: Vec::new(),
            script: None,
        };

        let secrets =
            StaticSecrets::new().insert("orgs/seven30/clickstack", "token", "mcp-secret-token");
        let client = default_http_client();
        let scope = Scope::new().with_input(json!({"svc": "checkout"}));

        let call = CallStep {
            grant: "clickstack".to_owned(),
            method: None,
            path: None,
            headers: Default::default(),
            body: None,
            tool: Some("clickstack_search".to_owned()),
            arguments: Some("{\"service\": input.svc, \"limit\": 5}".to_owned()),
            timeout: None,
        };
        let res = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &call,
            None,
            &scope,
            "steps.query",
        )
        .await
        .expect("MCP JSON tools/call succeeds");
        assert_eq!(res.output["structuredContent"]["count"], 2);
        assert_eq!(res.output["content"][0]["text"], "found 2 errors");

        // SSE response also parses cleanly.
        let sse_call = CallStep {
            grant: "sse_mcp".to_owned(),
            method: None,
            path: None,
            headers: Default::default(),
            body: None,
            tool: Some("ping".to_owned()),
            arguments: None,
            timeout: None,
        };
        let sse_res = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &sse_call,
            None,
            &scope,
            "steps.sse",
        )
        .await
        .expect("MCP SSE tools/call succeeds");
        assert_eq!(sse_res.output["content"][0]["text"], "sse-ok");

        // Disallowed tool fails at runtime too.
        let disallowed = CallStep {
            grant: "clickstack".to_owned(),
            method: None,
            path: None,
            headers: Default::default(),
            body: None,
            tool: Some("delete_everything".to_owned()),
            arguments: None,
            timeout: None,
        };
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &disallowed,
            None,
            &scope,
            "steps.bad_tool",
        )
        .await
        .expect_err("disallowed MCP tool must fail");
        assert!(err.contains("not allowed"), "{err}");
    }

    #[tokio::test]
    async fn oauth2_client_credentials_exchanges_token_and_injects_bearer_header() {
        use wiremock::matchers::body_string;

        let idp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/realms/seven30/protocol/openid-connect/token"))
            .and(header("content-type", "application/x-www-form-urlencoded"))
            .and(body_string(
                "grant_type=client_credentials&client_id=cicada-automation&client_secret=super-oauth-secret&scope=openid+profile",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "eyJ-mock-oidc-jwt",
                "token_type": "Bearer",
                "expires_in": 300
            })))
            .expect(1)
            .mount(&idp)
            .await;

        let cicada = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/goals"))
            .and(header("authorization", "Bearer eyJ-mock-oidc-jwt"))
            .and(body_json(json!({"title": "Fix checkout 500s"})))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id": "goal-42"})))
            .expect(1)
            .mount(&cicada)
            .await;

        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "inquest",
            "input": {"schema": {"type": "object"}},
            "grants": [{
                "name": "cicada",
                "http": {
                    "baseUrl": cicada.uri(),
                    "pathPrefixes": ["/v1/goals"],
                    "auth": {
                        "oauth2ClientCredentials": {
                            "tokenUrl": format!("{}/realms/seven30/protocol/openid-connect/token", idp.uri()),
                            "clientId": "cicada-automation",
                            "clientSecret": {
                                "path": "orgs/seven30/cicada",
                                "key": "client_secret"
                            },
                            "scope": "openid profile"
                        }
                    }
                }
            }],
            "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
        }))
        .unwrap();

        let secrets = StaticSecrets::new().insert(
            "orgs/seven30/cicada",
            "client_secret",
            "super-oauth-secret",
        );
        let client = default_http_client();
        let scope = Scope::new().with_input(json!({"title": "Fix checkout 500s"}));

        let call = CallStep {
            grant: "cicada".to_owned(),
            method: Some("POST".to_owned()),
            path: Some("\"/v1/goals\"".to_owned()),
            headers: Default::default(),
            body: Some("{\"title\": input.title}".to_owned()),
            tool: None,
            arguments: None,
            timeout: Some(daimyo_types::crd::Duration::from_secs(10)),
        };

        let res = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &spec,
            &call,
            None,
            &scope,
            "steps.create_goal",
        )
        .await
        .expect("OAuth2 HTTP call succeeds");
        assert_eq!(res.output, json!({"id": "goal-42"}));
        let recorded = res.input.to_string();
        assert!(
            !recorded.contains("super-oauth-secret") && !recorded.contains("eyJ-mock-oidc-jwt"),
            "neither client_secret nor access_token may appear in recorded input: {recorded}"
        );
    }

    #[tokio::test]
    async fn oauth2_client_credentials_handles_errors_and_org_secret_boundaries() {
        let idp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token-fail"))
            .respond_with(ResponseTemplate::new(401).set_body_json(
                json!({"error": "invalid_client", "secret_echo": "super-oauth-secret"}),
            ))
            .mount(&idp)
            .await;
        Mock::given(method("POST"))
            .and(path("/token-empty"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token": "   "})))
            .mount(&idp)
            .await;
        Mock::given(method("POST"))
            .and(path("/token-missing"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"token_type": "Bearer"})))
            .mount(&idp)
            .await;

        let target = MockServer::start().await;
        let secrets = StaticSecrets::new()
            .insert("orgs/seven30/cicada", "client_secret", "super-oauth-secret")
            .insert("orgs/other/cicada", "client_secret", "other-org-secret");
        let client = default_http_client();
        let scope = Scope::new();
        let call = CallStep {
            grant: "cicada".to_owned(),
            method: Some("GET".to_owned()),
            path: Some("\"/v1/goals\"".to_owned()),
            headers: Default::default(),
            body: None,
            tool: None,
            arguments: None,
            timeout: None,
        };

        let mk_spec = |token_path: &str, secret_path: &str| -> WorkflowSpec {
            serde_json::from_value(json!({
                "project": "inquest",
                "input": {"schema": {"type": "object"}},
                "grants": [{
                    "name": "cicada",
                    "http": {
                        "baseUrl": target.uri(),
                        "pathPrefixes": ["/v1/goals"],
                        "auth": {
                            "oauth2ClientCredentials": {
                                "tokenUrl": format!("{}{token_path}", idp.uri()),
                                "clientId": "cicada-automation",
                                "clientSecret": {
                                    "path": secret_path,
                                    "key": "client_secret"
                                }
                            }
                        }
                    }
                }],
                "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
            }))
            .unwrap()
        };

        // Non-2xx token endpoint failure (must not leak secret or raw token body).
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &mk_spec("/token-fail", "orgs/seven30/cicada"),
            &call,
            None,
            &scope,
            "steps.fail",
        )
        .await
        .expect_err("non-2xx token response must fail");
        assert!(err.contains("status 401"), "{err}");
        assert!(
            !err.contains("super-oauth-secret"),
            "error must never leak secret: {err}"
        );

        // Empty access_token fails.
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &mk_spec("/token-empty", "orgs/seven30/cicada"),
            &call,
            None,
            &scope,
            "steps.empty",
        )
        .await
        .expect_err("empty access_token must fail");
        assert!(err.contains("access_token"), "{err}");

        // Missing access_token fails.
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &mk_spec("/token-missing", "orgs/seven30/cicada"),
            &call,
            None,
            &scope,
            "steps.missing",
        )
        .await
        .expect_err("missing access_token must fail");
        assert!(err.contains("access_token"), "{err}");

        // Cross-org secret path is refused before reading secret or calling token_url.
        let err = execute(
            &client,
            &secrets,
            Some("orgs/seven30"),
            None,
            None,
            &mk_spec("/token-fail", "orgs/other/cicada"),
            &call,
            None,
            &scope,
            "steps.cross_org",
        )
        .await
        .expect_err("cross-org secret path must be refused");
        assert!(err.contains("outside org scope"), "{err}");
    }

    #[tokio::test]
    async fn task_token_auth_mints_purpose_bound_jwt_for_workflow_and_machine_calls() {
        use daimyo_identity::{CALL_TOKEN_PURPOSE, LocalSigner, TaskTokenIssuer};
        use std::sync::Arc;

        let org: OrgName = "seven30".parse().unwrap();
        let signer = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = TaskTokenIssuer::new(Url::parse("https://daimyo.example").unwrap(), signer);

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v4/effects/plan-save"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"saved": true})))
            .expect(1)
            .mount(&server)
            .await;

        let spec: WorkflowSpec = serde_json::from_value(json!({
            "project": "cicada",
            "input": {"schema": {"type": "object"}},
            "grants": [{
                "name": "cicada-effects",
                "http": {
                    "baseUrl": server.uri(),
                    "pathPrefixes": ["/v4/effects/plan-save"],
                    "auth": {
                        "taskToken": { "audience": "cicada-effects" }
                    }
                }
            }],
            "steps": [{"id": "noop", "timer": {"duration": "1s"}}]
        }))
        .unwrap();

        let call = CallStep {
            grant: "cicada-effects".to_owned(),
            method: Some("POST".to_owned()),
            path: Some("\"/v4/effects/plan-save\"".to_owned()),
            headers: Default::default(),
            body: Some("{\"intentId\": 7}".to_owned()),
            tool: None,
            arguments: None,
            timeout: Some(daimyo_types::crd::Duration::from_secs(10)),
        };

        let identity = CallIdentity {
            org: "seven30".into(),
            project: "cicada".into(),
            kind: "swarm",
            caller: "lead".into(),
            run: "01SWARM0000000000000000001".into(),
            swarm_id: Some("01SWARM0000000000000000001".into()),
        };

        let res = execute(
            &default_http_client(),
            &StaticSecrets::new(),
            Some("orgs/seven30"),
            Some(&issuer),
            Some(&identity),
            &spec,
            &call,
            None,
            &Scope::new(),
            "steps.plan_save",
        )
        .await
        .expect("taskToken HTTP call succeeds");
        assert_eq!(res.output, json!({"saved": true}));

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let auth_hdr = received[0]
            .headers
            .get("authorization")
            .expect("Authorization header sent")
            .to_str()
            .unwrap();
        let jwt = auth_hdr.strip_prefix("Bearer ").expect("Bearer prefix");
        assert!(
            !res.input.to_string().contains(jwt),
            "minted JWT must never appear in recorded step input"
        );

        // Decode JWT payload and verify claims.
        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3, "compact JWT has 3 segments");
        let payload_bytes = base64_url_decode(parts[1]);
        let claims: Value = serde_json::from_slice(&payload_bytes).unwrap();
        assert_eq!(claims["iss"], "https://daimyo.example/orgs/seven30");
        assert_eq!(
            claims["sub"],
            "swarm:seven30/cicada/lead/01SWARM0000000000000000001"
        );
        assert_eq!(claims["aud"], "cicada-effects");
        assert_eq!(claims["purpose"], CALL_TOKEN_PURPOSE);
        assert_eq!(claims["org"], "seven30");
        assert_eq!(claims["project"], "cicada");
        assert_eq!(claims["caller"], "lead");
        assert_eq!(claims["run"], "01SWARM0000000000000000001");
        assert_eq!(claims["swarm_id"], "01SWARM0000000000000000001");

        // Missing issuer fails closed.
        let err = execute(
            &default_http_client(),
            &StaticSecrets::new(),
            Some("orgs/seven30"),
            None,
            Some(&identity),
            &spec,
            &call,
            None,
            &Scope::new(),
            "steps.no_issuer",
        )
        .await
        .expect_err("missing issuer must fail");
        assert!(err.contains("no task token issuer"), "{err}");
    }

    fn base64_url_decode(input: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let mut buf: u32 = 0;
        let mut bits: u8 = 0;
        for b in input.bytes() {
            let v = match b {
                b'A'..=b'Z' => b - b'A',
                b'a'..=b'z' => b - b'a' + 26,
                b'0'..=b'9' => b - b'0' + 52,
                b'-' => 62,
                b'_' => 63,
                b'=' => continue,
                _ => panic!("invalid base64url byte {b}"),
            };
            buf = (buf << 6) | u32::from(v);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((buf >> bits) as u8);
            }
        }
        out
    }
}
