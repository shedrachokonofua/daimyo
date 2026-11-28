//! The caller's own identity across orgs (§14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use daimyo_identity::AuthError;
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::auth::{
    auth_problem, bearer_header, orgs_trusting_checked, task_token_org, unverified_claims,
};
use crate::state::ApiState;

/// One org that admits the caller's token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MeOrg {
    /// The org's name.
    pub name: String,
    /// The caller's principal id in that org (`user:<id>` for a person).
    pub principal: String,
}

/// The orgs that admit the caller's token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MeOrgs {
    /// Every admitting org, sorted by name.
    pub orgs: Vec<MeOrg>,
}

/// `GET /v1/me/orgs`: every org whose issuers authenticate the bearer token.
///
/// The token is checked exactly as an org-scoped route checks it, against each
/// org's mirrored issuers. A workload (task or session) token names the one
/// org that issued it and lists only that org. A token no org admits yields an
/// empty list; a token that is malformed, expired or badly signed is `401`.
/// Nothing is written.
#[utoipa::path(
    get,
    path = "/v1/me/orgs",
    tag = "me",
    responses(
        (status = 200, description = "The orgs that admit the token, sorted by name.", body = MeOrgs),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Never returned: listing the caller's own orgs needs no authorization beyond the token.", body = crate::dto::ProblemDoc),
        (status = 503, description = "An org's issuer keys or the store could not be reached and no org admitted the token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_my_orgs(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    match my_orgs(&state, &headers).await {
        Ok(orgs) => Json(MeOrgs { orgs }).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// How one org judged the token.
enum Verdict {
    /// The org admits the token as this principal.
    Admitted(Principal),
    /// The org does not admit the token; the token itself may be fine.
    NotAdmitted,
    /// The token is defective for an issuer the org trusts (signature, expiry).
    Defective,
    /// The org could not decide (store or JWKS unavailable).
    Unavailable(Problem),
}

async fn my_orgs(state: &ApiState, headers: &HeaderMap) -> Result<Vec<MeOrg>, Problem> {
    let token = bearer_header(headers)?;
    let issuer = unverified_claims(&token)
        .and_then(|claims| claims.get("iss").and_then(Value::as_str).map(str::to_owned))
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unauthenticated)
                .with_detail("the bearer token is not a JWT naming an issuer")
        })?;
    // A task token's `iss` names its one org; no other org can admit it.
    // Otherwise only the orgs that list the token's issuer can: asking the
    // rest would fetch discovery documents of issuers the token never touches.
    let candidates = match task_token_org(state, &token) {
        Some(org) => vec![org],
        None => orgs_trusting_checked(state, &issuer).await?,
    };
    let verdicts = futures::future::join_all(
        candidates
            .iter()
            .map(|org| verdict(state, org, &token))
            .collect::<Vec<_>>(),
    )
    .await;

    let mut orgs = Vec::new();
    let mut defective = false;
    let mut unavailable = None;
    for (org, verdict) in candidates.iter().zip(verdicts) {
        match verdict {
            Verdict::Admitted(principal) => orgs.push(MeOrg {
                name: org.to_string(),
                principal: principal.sub(),
            }),
            Verdict::NotAdmitted => {}
            Verdict::Defective => defective = true,
            Verdict::Unavailable(problem) => unavailable = Some(problem),
        }
    }
    if !orgs.is_empty() {
        orgs.sort_by(|a, b| a.name.cmp(&b.name));
        return Ok(orgs);
    }
    if defective {
        return Err(Problem::new(ProblemKind::Unauthenticated)
            .with_detail("the bearer token is malformed, expired or badly signed"));
    }
    match unavailable {
        Some(problem) => Err(problem),
        None => Ok(orgs),
    }
}

async fn verdict(state: &ApiState, org: &OrgName, token: &str) -> Verdict {
    let issuers = match state.issuers(org).await {
        Ok(issuers) => issuers,
        // A task token naming an org the store does not know: nobody admits it.
        Err(problem) if problem.status() == 404 => return Verdict::NotAdmitted,
        Err(problem) => return Verdict::Unavailable(problem),
    };
    match state
        .authenticator()
        .authenticate(org, &issuers, token)
        .await
    {
        Ok(principal) => Verdict::Admitted(principal),
        Err(
            AuthError::Malformed
            | AuthError::BadSignature
            | AuthError::Expired
            | AuthError::NotYetValid
            | AuthError::UnknownKey,
        ) => Verdict::Defective,
        Err(error @ AuthError::JwksUnavailable(_)) => Verdict::Unavailable(auth_problem(error)),
        Err(_) => Verdict::NotAdmitted,
    }
}
