//! Exec-scoped git proxy tokens (§10.3).
//!
//! A sandbox exec run by a workload gets one of these in its environment so
//! a real `git` inside the sandbox can reach the server's `/v1/git/` route.
//! The token names the workload, the sandbox and the exec, and expires with
//! the exec. It is signed by the org's task-token key like every task token,
//! but it is no runtime identity: its audience is [`GIT_PROXY_AUDIENCE`], so
//! the API's bearer check refuses it, and it carries
//! `purpose: `[`GIT_PROXY_PURPOSE`], so the token endpoint never exchanges it
//! (§7.6).

use chrono::{DateTime, Utc};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::authenticator::{TaskTokenClaims, map_task};
use crate::error::AuthError;

/// The one audience of a git proxy token.
pub const GIT_PROXY_AUDIENCE: &str = "daimyo-git";

/// The `purpose` every git proxy token carries.
pub const GIT_PROXY_PURPOSE: &str = "git-proxy";

/// A lease fence bound into a git proxy token: pushes made with the token
/// are refused once the lease on `resource` is no longer held with exactly
/// `fencing_token` (roadmap #16, D7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitFenceClaim {
    /// The leased resource key.
    pub resource: String,
    /// The fencing token the lease grant carried.
    pub fencing_token: i64,
}

/// What a git proxy token says, once verified.
#[derive(Clone, Debug, PartialEq)]
pub struct GitProxyIdentity {
    /// The workload the exec ran on behalf of.
    pub principal: Principal,
    /// The sandbox the exec ran in.
    pub sandbox: String,
    /// The exec the token was minted for.
    pub exec: String,
    /// When the token stops being accepted.
    pub expires_at: DateTime<Utc>,
    /// The lease fence pushes must still satisfy, if one was bound.
    pub fence: Option<GitFenceClaim>,
    /// The leases the caller held when the token was minted, derived by the
    /// server (a swarm sandbox call): pushes need every one still held.
    pub held_fences: Vec<GitFenceClaim>,
    /// Pushes need a held lease: with no [`Self::held_fences`], every push
    /// is refused (the caller held none when the token was minted).
    pub lease_required: bool,
}

/// The extra claims of a git proxy token, beside the workload's own.
#[derive(Serialize, Deserialize)]
pub(crate) struct GitProxyExtra {
    pub(crate) sandbox: String,
    pub(crate) exec: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fence: Option<GitFenceClaim>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) held_fences: Vec<GitFenceClaim>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) lease_required: bool,
}

/// Turns the verified `claims` of a token `org` signed into the identity a
/// git proxy token carries, refusing anything that is not one: another
/// `purpose` or none, an `exp` at or before `now` (no leeway: an exec's
/// token never outlives it), or claims that name no workload of `org`.
pub(crate) fn identity_from_verified(
    org: &OrgName,
    claims: Value,
    now: DateTime<Utc>,
) -> Result<GitProxyIdentity, AuthError> {
    if claims.get("purpose").and_then(Value::as_str) != Some(GIT_PROXY_PURPOSE) {
        return Err(AuthError::PurposeBound);
    }
    let expires_at = claims
        .get("exp")
        .and_then(Value::as_i64)
        .and_then(|exp| DateTime::from_timestamp(exp, 0))
        .ok_or(AuthError::InvalidClaims)?;
    if expires_at <= now {
        return Err(AuthError::Expired);
    }
    let extra: GitProxyExtra =
        serde_json::from_value(claims.clone()).map_err(|_| AuthError::InvalidClaims)?;
    if extra.sandbox.is_empty() || extra.exec.is_empty() {
        return Err(AuthError::InvalidClaims);
    }
    let typed: TaskTokenClaims =
        serde_json::from_value(claims).map_err(|_| AuthError::InvalidTaskToken)?;
    let principal = map_task(org, typed)?;
    Ok(GitProxyIdentity {
        principal,
        sandbox: extra.sandbox,
        exec: extra.exec,
        expires_at,
        fence: extra.fence,
        held_fences: extra.held_fences,
        lease_required: extra.lease_required,
    })
}
