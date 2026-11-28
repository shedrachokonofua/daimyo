//! Bearer authentication for the HTTP API (§7.1).

use std::sync::Arc;

use axum::extract::Request;
use axum::http::header::AUTHORIZATION;
use axum::middleware::Next;
use axum::response::Response;
use daimyo_identity::AuthError;
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::Value;

use crate::state::ApiState;

/// The extension key the authenticated principal is stored under.
///
/// Handlers take `Principal` from the request extensions, so a route that is
/// reachable without a token simply does not extract it.
pub const PRINCIPAL: &str = "daimyo.principal";

/// Authenticates the bearer token of `request` (§7.1, §14.3).
///
/// The org is the task token's own org when it carries one, else the path's,
/// else the `org` query parameter's, else the org of the resource row the
/// route addresses. A request that names no org (`/v1/approvals`,
/// `/v1/memory-stores/{store}`, …) takes the one org that trusts the token's
/// issuer and accepts its claims, so the engine's authorization sees the
/// principal's real org and denies cross-org access.
pub async fn authenticate(
    axum::extract::State(state): axum::extract::State<Arc<ApiState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let token = match bearer(&request) {
        Ok(token) => token,
        Err(problem) => return crate::problem_response(problem),
    };

    let principal = match org_source(&state, &request, &token) {
        OrgSource::Known(org) => authenticate_in(&state, &org, &token).await,
        OrgSource::FromResource(id) => match state.task_org(&id).await {
            Ok(org) => authenticate_in(&state, &org, &token).await,
            Err(problem) => Err(problem),
        },
        OrgSource::Unknown => principal_from_issuer(&state, &token).await,
    };
    match principal {
        Ok(principal) => {
            request.extensions_mut().insert(principal);
            next.run(request).await
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// Authenticates `token` for `org` against the org's trusted issuers.
pub(crate) async fn authenticate_in(
    state: &ApiState,
    org: &OrgName,
    token: &str,
) -> Result<Principal, Problem> {
    let issuers = state.issuers(org).await?;
    state
        .authenticator()
        .authenticate(org, &issuers, token)
        .await
        .map_err(auth_problem)
}

/// The principal of a token that names no org (§14.3): the one org that trusts
/// the token's issuer and accepts its claims.
///
/// No such org is a failed authentication (401). Several orgs accepting the
/// token is a request defect, not a failed identity check: the caller must say
/// which org to act in (422 `org-required`).
async fn principal_from_issuer(state: &ApiState, token: &str) -> Result<Principal, Problem> {
    let issuer = unverified_claims(token)
        .and_then(|claims| claims.get("iss").and_then(Value::as_str).map(str::to_owned))
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unauthenticated)
                .with_detail("the bearer token names no issuer")
        })?;
    let orgs = orgs_trusting(state, &issuer).await;
    if orgs.is_empty() {
        return Err(Problem::new(ProblemKind::Unauthenticated)
            .with_detail("no organization trusts the token's issuer"));
    }
    let mut accepted = Vec::new();
    for org in &orgs {
        if let Ok(principal) = authenticate_in(state, org, token).await {
            accepted.push(principal);
        }
    }
    match accepted.len() {
        1 => Ok(accepted.remove(0)),
        0 => Err(Problem::new(ProblemKind::Unauthenticated)
            .with_detail("the token does not verify for any organization that trusts its issuer")),
        _ => Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("several organizations accept this token: pass ?org=<org> to choose one")
            .with_extra("reason", serde_json::json!("org-required"))),
    }
}

/// The orgs whose spec lists `issuer` among its trusted issuers.
pub(crate) async fn orgs_trusting(state: &ApiState, issuer: &str) -> Vec<OrgName> {
    let Ok(mut tx) = state.store().engine_tx().await else {
        return Vec::new();
    };
    let rows = daimyo_store::orgs::list(&mut tx).await.unwrap_or_default();
    drop(tx);
    let issuer = issuer.trim_end_matches('/');
    rows.into_iter()
        .filter(|row| {
            serde_json::from_value::<daimyo_types::crd::OrgSpec>(row.spec.clone()).is_ok_and(
                |spec| {
                    spec.issuers
                        .iter()
                        .any(|trusted| trusted.issuer.as_str().trim_end_matches('/') == issuer)
                },
            )
        })
        .filter_map(|row| OrgName::new(row.org_id).ok())
        .collect()
}

/// The orgs whose spec lists `issuer` among its trusted issuers, sorted by
/// name.
///
/// Unlike [`orgs_trusting`], a store failure is reported, so a caller that
/// must not mistake "could not look" for "no orgs" can tell the two apart.
pub(crate) async fn orgs_trusting_checked(
    state: &ApiState,
    issuer: &str,
) -> Result<Vec<OrgName>, Problem> {
    let unavailable =
        |err: daimyo_store::StoreError| crate::state::unavailable(format!("database error: {err}"));
    let mut tx = state.store().engine_tx().await.map_err(unavailable)?;
    let rows = daimyo_store::orgs::list(&mut tx)
        .await
        .map_err(unavailable)?;
    drop(tx);
    let issuer = issuer.trim_end_matches('/');
    // `daimyo_store::orgs::list` orders by `org_id`.
    Ok(rows
        .into_iter()
        .filter(|row| {
            serde_json::from_value::<daimyo_types::crd::OrgSpec>(row.spec.clone()).is_ok_and(
                |spec| {
                    spec.issuers
                        .iter()
                        .any(|trusted| trusted.issuer.as_str().trim_end_matches('/') == issuer)
                },
            )
        })
        .filter_map(|row| OrgName::new(row.org_id).ok())
        .collect())
}

/// The `org` query parameter of a list request, when it names a valid org.
fn query_org(request: &Request) -> Option<OrgName> {
    request.uri().query().and_then(|query| {
        query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key == "org")
                .then_some(value)
                .and_then(|org| OrgName::new(org).ok())
        })
    })
}

/// Where the org of a request comes from, before any database read.
enum OrgSource {
    /// The org is already known.
    Known(OrgName),
    /// The org must be read from the resource row (task, sandbox, workflow
    /// run or approval).
    FromResource(String),
    /// No org could be determined.
    Unknown,
}

/// The bearer token of `request`, without the scheme.
fn bearer(request: &Request) -> Result<String, Problem> {
    bearer_header(request.headers())
}

/// The bearer token of a request's headers, without the scheme.
pub(crate) fn bearer_header(headers: &axum::http::HeaderMap) -> Result<String, Problem> {
    let header = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unauthenticated)
                .with_detail("the request carries no bearer token")
        })?;
    let token = header
        .strip_prefix("Bearer ")
        .or_else(|| header.strip_prefix("bearer "))
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unauthenticated)
                .with_detail("the Authorization header is not a bearer token")
        })?;
    Ok(token.trim().to_owned())
}

/// The org the caller acts in.
///
/// A task token's `iss` names the org it was issued for, so that org is used
/// and a task presented under another org's path is denied by the engine
/// rather than silently re-scoped.
fn org_source(state: &ApiState, request: &Request, token: &str) -> OrgSource {
    if let Some(org) = task_token_org(state, token) {
        return OrgSource::Known(org);
    }
    if let Some(org) = path_org(request) {
        return OrgSource::Known(org);
    }
    if let Some(org) = query_org(request) {
        return OrgSource::Known(org);
    }
    match path_resource(request) {
        Some(id) => OrgSource::FromResource(id),
        None => OrgSource::Unknown,
    }
}

/// The org a Daimyo task token was issued for, from its `iss` claim.
///
/// The claim is read without verification; the authenticator verifies the
/// signature and the org afterwards, so a forged `iss` only changes which
/// issuer list is consulted, never what is accepted.
pub(crate) fn task_token_org(state: &ApiState, token: &str) -> Option<OrgName> {
    let claims = unverified_claims(token)?;
    let issuer = claims.get("iss").and_then(Value::as_str)?;
    let base = format!(
        "{}/orgs/",
        state.public_base_url.as_str().trim_end_matches('/')
    );
    let org = issuer.strip_prefix(&base)?;
    OrgName::new(org).ok()
}

/// The `org` path parameter of the matched route, when it has one.
///
/// Both `/v1/orgs/{org}` and the A2A facade's `/a2a/{org}/…` carry the org
/// first, so the same bearer check serves both bindings.
fn path_org(request: &Request) -> Option<OrgName> {
    let path = request.uri().path();
    let mut segments = path.trim_start_matches('/').split('/');
    match segments.next()? {
        "v1" => {
            if segments.next()? != "orgs" {
                return None;
            }
            OrgName::new(segments.next()?).ok()
        }
        "a2a" => OrgName::new(segments.next()?).ok(),
        _ => None,
    }
}

/// The resource id of a route that addresses one without its org.
///
/// `/v1/tasks/{id}`, `/v1/sandboxes/{id}`, `/v1/workflow-runs/{id}` and
/// `/v1/approvals/{id}` carry no org in the path; an action suffix like
/// `:cancel` or `:resolve` is stripped. This middleware is synchronous, so
/// the row cannot be read here: the id string is returned and
/// [`ApiState::task_org`] reads the first matching task, workflow run, human
/// task or sandbox row.
fn path_resource(request: &Request) -> Option<String> {
    let path = request.uri().path();
    let mut segments = path.trim_start_matches('/').split('/');
    if segments.next()? != "v1" {
        return None;
    }
    let kind = segments.next()?;
    if !matches!(
        kind,
        "tasks" | "sandboxes" | "workflow-runs" | "approvals" | "sessions"
    ) {
        return None;
    }
    let segment = segments.next()?;
    Some(action_suffix(segment).to_owned())
}

/// The id in a path segment, with an action suffix removed (`:cancel`, `:resolve`).
fn action_suffix(segment: &str) -> &str {
    segment.split_once(':').map(|(id, _)| id).unwrap_or(segment)
}

/// The task id on a resource route, when the segment parses as one.
///
/// Task tokens name their own org directly, so this only serves bearer
/// tokens on resource routes; the org then comes from the row.
#[allow(dead_code)]
fn path_task(request: &Request) -> Option<daimyo_types::ids::TaskId> {
    let id = path_resource(request)?;
    daimyo_types::ids::TaskId::new(&id).ok()
}
/// Decodes a JWT payload without verifying it.
pub(crate) fn unverified_claims(token: &str) -> Option<serde_json::Value> {
    use base64::Engine;

    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Maps an authentication failure onto its problem (§16).
pub(crate) fn auth_problem(error: AuthError) -> Problem {
    let detail = match error {
        AuthError::JwksUnavailable(_) => {
            return Problem::new(ProblemKind::Unavailable)
                .with_detail("the issuer's keys could not be fetched");
        }
        other => other.to_string(),
    };
    Problem::new(ProblemKind::Unauthenticated).with_detail(detail)
}
