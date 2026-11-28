//! MCP over Streamable HTTP at `/mcp`, bearer-authenticated like REST (F2).
//!
//! Supports the latest MCP `2026-07-28` protocol in pure stateless mode (no
//! `Mcp-Session-Id`, no `GET /mcp` or `DELETE /mcp`), including:
//! - unbuffered streaming SSE + `notifications/progress` on `POST /mcp`;
//! - MCP Tasks (`io.modelcontextprotocol/tasks`, SEP-2663) backed by Postgres;
//! - MCP Events (`io.modelcontextprotocol/events`, SEP-3415) with `poll`,
//!   `push` (`events/stream`), and `webhook` (`events/subscribe` /
//!   `events/unsubscribe`) delivery modes.

mod events;
mod tasks;
mod tools;
mod webhooks;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::ToolCallContext;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CancelTaskParams, CustomRequest, CustomResult,
    ErrorData, ExtensionCapabilities, GetTaskParams, GetTaskResult, UpdateTaskParams,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::StreamableHttpServerConfig;
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager as McpSessions;
use rmcp::{RoleServer, ServerHandler};
use serde_json::{Value, json};

use crate::auth::orgs_trusting;
use crate::state::ApiState;

pub use tools::TOOL_NAMES;
pub use webhooks::McpWebhookWorker;

/// `POST /mcp` — the Streamable HTTP endpoint (F2).
///
/// The bearer token is verified exactly like REST before the request reaches
/// rmcp: missing or invalid tokens get 401 with `WWW-Authenticate: Bearer
/// resource_metadata=…` pointing at the RFC 9728 document, so OAuth-capable
/// clients (Open WebUI) discover the org issuers.
#[utoipa::path(
    post,
    path = "/mcp",
    tag = "mcp",
    request_body(content = crate::dto::JsonDoc, description = "An MCP JSON-RPC 2.0 message (Streamable HTTP)."),
    responses(
        (status = 200, description = "The MCP JSON-RPC 2.0 response.", body = crate::dto::JsonDoc),
        (status = 401, description = "No valid bearer token; `WWW-Authenticate` names the RFC 9728 metadata.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn mcp(
    State(state): State<Arc<ApiState>>,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    let principal = match authenticate_header(&state, &headers, uri.query()).await {
        Ok(principal) => principal,
        Err(detail) => return unauthorized(&state, detail),
    };
    let service = DaimyoMcp::with_principal(state.clone(), principal);
    let mut http_service = rmcp::transport::streamable_http_server::StreamableHttpService::new(
        move || Ok(service.clone()),
        Arc::new(McpSessions::default()),
        mcp_config(&state),
    );
    let request = match http_request(&headers, body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    match service_call(&mut http_service, request).await {
        Ok(response) => axum_response(response),
        Err(response) => response,
    }
}

/// The rmcp transport configuration of `/mcp` (§14.3).
///
/// Stateless: every tool, task, and event stream is request-scoped (the
/// principal comes from the bearer token of each POST, and state lives in
/// Postgres + NATS JetStream), so no `Mcp-Session-Id` is issued and any
/// replica answers any request. Simple tool answers remain `application/json`,
/// while handlers that emit notifications (`notifications/progress` or
/// `events/stream`) stream directly as `text/event-stream`.
///
/// `Host` validation stays on (DNS-rebinding protection) with the hosts the
/// state allows: the public base URL host, loopback and the in-cluster
/// Service names.
fn mcp_config(state: &ApiState) -> StreamableHttpServerConfig {
    StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(super::MCP_BODY_LIMIT)
        .with_allowed_hosts(state.mcp_allowed_hosts().iter().cloned())
}

/// Calls the rmcp tower service (isolated for its error type).
async fn service_call(
    service: &mut rmcp::transport::streamable_http_server::StreamableHttpService<
        DaimyoMcp,
        McpSessions,
    >,
    request: http::Request<axum::body::Body>,
) -> Result<
    http::Response<http_body_util::combinators::BoxBody<bytes::Bytes, std::convert::Infallible>>,
    Response,
> {
    use tower_service::Service as _;
    service.call(request).await.map_err(|_| {
        crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail("the MCP service failed"),
        )
    })
}

/// Rebuilds an http request from the axum parts for the rmcp tower service.
fn http_request(
    headers: &HeaderMap,
    body: String,
) -> Result<http::Request<axum::body::Body>, Response> {
    let mut builder = http::Request::builder().method("POST").uri("/mcp");
    for (name, value) in headers.iter() {
        if let Ok(value) = http::HeaderValue::from_bytes(value.as_bytes()) {
            builder = builder.header(name.as_str(), value);
        }
    }
    builder.body(axum::body::Body::from(body)).map_err(|_| {
        crate::problem_response(
            Problem::new(ProblemKind::InvalidInput).with_detail("the MCP request is malformed"),
        )
    })
}

/// Passes the rmcp boxed response straight through to axum without buffering.
///
/// Preserves `application/json` for simple single-response tool calls while
/// allowing `text/event-stream` SSE responses to flush incrementally and
/// propagate client disconnects into rmcp's cancellation token.
fn axum_response(
    response: http::Response<
        http_body_util::combinators::BoxBody<bytes::Bytes, std::convert::Infallible>,
    >,
) -> Response {
    let (parts, body) = response.into_parts();
    let mut response = Response::builder().status(parts.status);
    for (name, value) in parts.headers.iter() {
        response = response.header(name.as_str(), value.as_bytes());
    }
    response
        .body(axum::body::Body::new(body))
        .unwrap_or_else(|_| {
            crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail("the MCP response failed"),
            )
        })
}

/// The 401 detail when the request names no org and none follows from the token.
const NO_ORG: &str = "no organization: send X-Daimyo-Org or ?org=";
/// The 401 detail when the token does not verify for the org.
const NO_TOKEN: &str =
    "the request carries no valid bearer token; see resource_metadata for the issuers";

/// Verifies the bearer token exactly like the REST middleware (§14.3).
///
/// MCP has no org in its path, so the org is, in order: the `X-Daimyo-Org`
/// header, the `?org=` query parameter, the org a task token's `iss` names,
/// and otherwise the one org that trusts the token's issuer and accepts its
/// claims. Returns the principal, or the 401 detail: [`NO_ORG`] when no org
/// resolves (none or several accept the token), [`NO_TOKEN`] otherwise.
async fn authenticate_header(
    state: &ApiState,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Result<Principal, &'static str> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or(NO_TOKEN)?
        .to_owned();
    let named = headers
        .get("x-daimyo-org")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim().to_owned())
        .or_else(|| {
            url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
                .find(|(key, _)| key == "org")
                .map(|(_, value)| value.into_owned())
        });
    if let Some(named) = named {
        let org = OrgName::new(named).map_err(|_| NO_ORG)?;
        return authenticate_for(state, &org, &token).await.ok_or(NO_TOKEN);
    }
    if let Some(org) = task_token_org(state, &token) {
        return authenticate_for(state, &org, &token).await.ok_or(NO_TOKEN);
    }
    let issuer = unverified_issuer(&token).ok_or(NO_TOKEN)?;
    let mut accepted = Vec::new();
    for org in orgs_trusting(state, &issuer).await {
        if let Some(principal) = authenticate_for(state, &org, &token).await {
            accepted.push(principal);
        }
    }
    match accepted.len() {
        1 => Ok(accepted.remove(0)),
        _ => Err(NO_ORG),
    }
}

/// Authenticates `token` against `org`'s issuers.
async fn authenticate_for(state: &ApiState, org: &OrgName, token: &str) -> Option<Principal> {
    let issuers = state.issuers(org).await.ok()?;
    state
        .authenticator()
        .authenticate(org, &issuers, token)
        .await
        .ok()
}

/// The token's `iss`, read without verifying the signature.
fn unverified_issuer(token: &str) -> Option<String> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let claims: Value = serde_json::from_slice(&bytes).ok()?;
    claims.get("iss").and_then(Value::as_str).map(str::to_owned)
}

/// The org a Daimyo task token was issued for, from its unverified `iss`.
fn task_token_org(state: &ApiState, token: &str) -> Option<OrgName> {
    let issuer = unverified_issuer(token)?;
    let base = format!(
        "{}/orgs/",
        state.public_base_url.as_str().trim_end_matches('/')
    );
    OrgName::new(issuer.strip_prefix(&base)?).ok()
}

/// 401 with the RFC 9728 resource-metadata challenge (§14.3, F2).
fn unauthorized(state: &ApiState, detail: &str) -> Response {
    let metadata = format!(
        "{}/.well-known/oauth-protected-resource",
        state.public_base_url.as_str().trim_end_matches('/')
    );
    (
        StatusCode::UNAUTHORIZED,
        [
            (
                header::WWW_AUTHENTICATE,
                format!("Bearer resource_metadata=\"{metadata}\""),
            ),
            (header::CONTENT_TYPE, "application/problem+json".to_owned()),
        ],
        serde_json::to_string(
            &Problem::new(ProblemKind::Unauthenticated)
                .with_detail(detail)
                .to_json(),
        )
        .unwrap_or_else(|_| "{}".to_owned()),
    )
        .into_response()
}

/// `GET /.well-known/oauth-protected-resource` (RFC 9728).
///
/// `resource` is the API base; `authorization_servers` are the distinct org
/// issuer URLs, so OAuth clients learn where to get a token.
#[utoipa::path(
    get,
    path = "/.well-known/oauth-protected-resource",
    tag = "mcp",
    responses(
        (status = 200, description = "The RFC 9728 protected resource metadata.", body = crate::dto::JsonDoc),
        (status = 503, description = "The org registry could not be read.", body = crate::dto::ProblemDoc),
    ),
)]
pub async fn protected_resource(State(state): State<Arc<ApiState>>) -> Response {
    let base = state
        .public_base_url
        .as_str()
        .trim_end_matches('/')
        .to_owned();
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()),
            );
        }
    };
    let orgs = daimyo_store::orgs::list(&mut tx).await.unwrap_or_default();
    drop(tx);
    let mut servers = BTreeMap::new();
    for row in orgs {
        if let Ok(spec) = serde_json::from_value::<daimyo_types::crd::OrgSpec>(row.spec) {
            for issuer in spec.issuers {
                servers.insert(
                    issuer.issuer.to_string(),
                    Value::String(issuer.issuer.to_string()),
                );
            }
        }
    }
    axum::Json(json!({
        "resource": base,
        "authorization_servers": servers.into_keys().collect::<Vec<_>>(),
        "bearer_methods_supported": ["header"],
    }))
    .into_response()
}

/// The MCP server: one clone per request, carrying its principal.
#[derive(Clone)]
pub struct DaimyoMcp {
    /// Shared API state (admission, store, sandbox, issuers).
    state: Arc<ApiState>,
    /// The bearer-authenticated caller every tool, task, and event authorizes as.
    principal: Principal,
    /// The tool router, built once per clone.
    router: ToolRouter<Self>,
}

impl DaimyoMcp {
    /// A server answering as `principal`.
    pub fn with_principal(state: Arc<ApiState>, principal: Principal) -> Self {
        let router = tools::build_router(principal.org());
        Self {
            state,
            principal,
            router,
        }
    }

    /// The state and the principal this clone answers as.
    pub(super) fn parts(&self) -> (&ApiState, &Principal) {
        (&self.state, &self.principal)
    }
}

impl ServerHandler for DaimyoMcp {
    fn get_info(&self) -> rmcp::model::ServerConfig {
        let mut extensions = ExtensionCapabilities::new();
        extensions.insert(
            events::EVENTS_EXTENSION_ID.to_owned(),
            serde_json::from_value(json!({ "listChanged": false })).unwrap_or_default(),
        );
        rmcp::model::ServerConfig::new(
            rmcp::model::ServerCapabilities::builder()
                .enable_tools()
                .enable_extensions_with(extensions)
                .enable_tasks()
                .build(),
        )
        .with_instructions(format!(
            "Daimyo agent control plane: start tasks, tail events, manage sandboxes. \
             This connection is signed in as `{}` in org `{}`: every tool acts in that org, \
             and each tool's `org` argument defaults to it.",
            self.principal.sub(),
            self.principal.org()
        ))
    }

    fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<rmcp::model::ListToolsResult, ErrorData>>
    + rmcp::service::MaybeSendFuture
    + '_ {
        std::future::ready(Ok(rmcp::model::ListToolsResult {
            tools: self.router.list_all(),
            ..Default::default()
        }))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let ctx = ToolCallContext::new(self, request, context);
        match self.router.call(ctx).await {
            Ok(response) => Ok(response),
            Err(error) => {
                if error.code == rmcp::model::ErrorCode::METHOD_NOT_FOUND {
                    return Err(ErrorData::invalid_params(
                        format!("unknown tool: {}", error.message),
                        None,
                    ));
                }
                Err(error)
            }
        }
    }

    async fn get_task(
        &self,
        request: GetTaskParams,
        context: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, ErrorData> {
        tasks::get_task(self, request, context).await
    }

    async fn update_task(
        &self,
        request: UpdateTaskParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        tasks::update_task(self, request, context).await
    }

    async fn cancel_task(
        &self,
        request: CancelTaskParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        tasks::cancel_task(self, request, context).await
    }

    async fn on_custom_request(
        &self,
        request: CustomRequest,
        context: RequestContext<RoleServer>,
    ) -> Result<CustomResult, ErrorData> {
        events::handle_custom_request(self, request, context).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_advertise_tools_tasks_and_events_extensions() {
        let mut extensions = ExtensionCapabilities::new();
        extensions.insert(
            events::EVENTS_EXTENSION_ID.to_owned(),
            serde_json::from_value(json!({ "listChanged": false })).unwrap(),
        );
        let caps = rmcp::model::ServerCapabilities::builder()
            .enable_tools()
            .enable_extensions_with(extensions)
            .enable_tasks()
            .build();
        assert!(caps.supports_tasks());
        let exts = caps.extensions.expect("extensions map");
        assert!(exts.contains_key(rmcp::model::TASKS_EXTENSION_ID));
        assert_eq!(
            serde_json::to_value(&exts[events::EVENTS_EXTENSION_ID]).unwrap(),
            json!({ "listChanged": false })
        );
    }
}
