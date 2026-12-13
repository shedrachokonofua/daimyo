//! RFC 8693 token exchange for workload tokens (§7.6).
//!
//! A service that received a workload token addressed to itself presents it
//! at the org's token endpoint and receives a token for the same workload
//! addressed to another audience. [`crate::Authenticator::verify_subject_token`]
//! verifies what was presented, [`exchange_permitted`] is the org's policy,
//! and [`crate::TaskTokenIssuer::exchange`] signs the new token.

use chrono::{DateTime, Utc};
use daimyo_types::crd::{DAIMYO_AUDIENCE, TokenExchangeRule};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::workload::Workload;
use serde_json::{Map, Value, json};

use crate::authenticator::{TaskTokenClaims, map_task};
use crate::error::AuthError;

/// The `grant_type` of a token exchange (RFC 8693 §2.1).
pub const TOKEN_EXCHANGE_GRANT_TYPE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";

/// The token type of an OAuth access token (RFC 8693 §3): what the endpoint
/// issues, and what a subject token is presented as.
pub const ACCESS_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:access_token";

/// The token type of a JWT (RFC 8693 §3): also accepted for a subject token,
/// since every workload token is one.
pub const JWT_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:jwt";

/// Longest an exchanged token lives, in seconds. It never outlives the token
/// it was exchanged for.
pub const EXCHANGED_TOKEN_TTL_SECONDS: i64 = 300;

/// The claims an exchanged token takes from its subject token, verbatim.
/// Together they are the workload's identity: who it is, what it runs, who
/// started it, for whom it acts, and the run its calls belong to. Every
/// other claim of the subject token is left behind, so a claim a later token
/// kind adds is not carried into another audience by default.
const IDENTITY_CLAIMS: [&str; 12] = [
    "sub",
    "run",
    "org",
    "project",
    "agent",
    "revision",
    "operation",
    "trust",
    "trigger",
    "act",
    "swarm_id",
    "swarm_alias",
];

/// Whether `rules` let a workload token addressed to `from` be exchanged for
/// one addressed to `audience`. No rule means no exchange, and no rule ever
/// yields the Daimyo API's own audience.
pub fn exchange_permitted(rules: &[TokenExchangeRule], from: &str, audience: &str) -> bool {
    audience != DAIMYO_AUDIENCE && rules.iter().any(|rule| rule.permits(from, audience))
}

/// A workload token an org issued, verified and accepted as the subject of an
/// exchange: signed by the org's key, unexpired, carrying no `purpose`, and
/// naming a task or a session of the org.
#[derive(Clone, Debug)]
pub struct SubjectToken {
    claims: Map<String, Value>,
    principal: Principal,
    audience: String,
    expires_at: DateTime<Utc>,
}

impl SubjectToken {
    /// Accepts the verified `claims` of a token `org` issued. `exp` is checked
    /// against `now` without leeway: an exchanged token never outlives its
    /// subject token, so one already past `exp` yields nothing.
    pub(crate) fn from_verified(
        org: &OrgName,
        claims: Value,
        now: DateTime<Utc>,
    ) -> Result<Self, AuthError> {
        let Value::Object(claims) = claims else {
            return Err(AuthError::InvalidClaims);
        };
        if claims.contains_key("purpose") {
            return Err(AuthError::PurposeBound);
        }
        let audience = match claims.get("aud") {
            Some(Value::String(audience)) if !audience.is_empty() => audience.clone(),
            _ => return Err(AuthError::InvalidAudience),
        };
        let expires_at = claims
            .get("exp")
            .and_then(Value::as_i64)
            .and_then(|exp| DateTime::from_timestamp(exp, 0))
            .ok_or(AuthError::InvalidClaims)?;
        if expires_at <= now {
            return Err(AuthError::Expired);
        }
        let typed: TaskTokenClaims = serde_json::from_value(Value::Object(claims.clone()))
            .map_err(|_| AuthError::InvalidTaskToken)?;
        let principal = map_task(org, typed)?;
        Ok(Self {
            claims,
            principal,
            audience,
            expires_at,
        })
    }

    /// The workload the token identifies, as a principal.
    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    /// The token's `sub`.
    pub fn sub(&self) -> String {
        self.principal.sub()
    }

    /// The task or session the token identifies.
    pub fn workload(&self) -> &Workload {
        self.principal
            .workload()
            .expect("a subject token names a workload")
    }

    /// The token's `act` claim as it was signed, when it carries one.
    pub fn act(&self) -> Option<&Value> {
        self.claims.get("act")
    }

    /// The one audience the token is addressed to.
    pub fn audience(&self) -> &str {
        &self.audience
    }

    /// The token's `exp`.
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }

    /// The payload of a token for the same workload addressed to `audience`:
    /// the identity claims verbatim, and `iss`, `aud`, `iat` and `exp` as given.
    pub(crate) fn exchanged_claims(
        &self,
        issuer: &str,
        audience: &str,
        iat: i64,
        exp: i64,
    ) -> Map<String, Value> {
        let mut claims: Map<String, Value> = IDENTITY_CLAIMS
            .iter()
            .filter_map(|name| {
                self.claims
                    .get(*name)
                    .map(|value| ((*name).to_owned(), value.clone()))
            })
            .collect();
        claims.insert("iss".to_owned(), json!(issuer));
        claims.insert("aud".to_owned(), json!(audience));
        claims.insert("iat".to_owned(), json!(iat));
        claims.insert("exp".to_owned(), json!(exp));
        claims
    }
}

/// A token [`crate::TaskTokenIssuer::exchange`] signed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExchangedToken {
    /// The compact JWT.
    pub token: String,
    /// The token's `exp`.
    pub expires_at: DateTime<Utc>,
    /// Seconds from the token's `iat` to its `exp`.
    pub expires_in: u64,
}
