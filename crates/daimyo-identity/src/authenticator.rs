//! Inbound bearer authentication (§7.1, P1).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::principal::{Actor, Principal};
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::error::AuthError;
use crate::jwk::Jwks;
use crate::jwt;
use crate::jwt::issuer_eq;

/// Minimum time between JWKS refreshes for one issuer (§7.1).
pub const MIN_JWKS_REFRESH: Duration = Duration::from_secs(30);

/// One trusted OIDC issuer from `Org.spec.issuers` (P1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IssuerConfig {
    /// Issuer URL; matched against the token `iss` claim.
    pub issuer: Url,
    /// JWKS document for this issuer. Unknown `kid`s refresh it, at most every 30 seconds.
    pub jwks_uri: Url,
    /// Accepted `aud` values. A token is accepted when `aud` contains any of them.
    pub audiences: Vec<String>,
    /// Claim that carries the principal id (`preferred_username`, `project_path`, …).
    pub principal_claim: String,
    /// Prefix applied to the principal claim. `user:` yields [`Principal::User`].
    pub principal_prefix: String,
    /// Optional claim carrying group names. Absent or non-array claims yield no groups.
    pub groups_claim: Option<String>,
}

impl IssuerConfig {
    /// Whether this issuer's prefix maps to a human user (P1).
    pub fn is_user(&self) -> bool {
        self.principal_prefix == "user:"
    }
}

/// Verifies run tokens against Daimyo's own JWKS, without an HTTP fetch.
#[derive(Clone, Debug)]
pub struct RunTokenVerifier {
    /// Issuer base URL; an org's issuer is `<base>/orgs/<org>`.
    pub base_url: Url,
    keys: Jwks,
}

impl RunTokenVerifier {
    /// Verifies run tokens against an already-fetched JWKS for every org under `base_url`.
    pub fn new(base_url: Url, keys: Jwks) -> Self {
        Self { base_url, keys }
    }

    /// The issuer URL Daimyo publishes for `org`.
    pub fn issuer_url(&self, org: &OrgName) -> Url {
        issuer_url(&self.base_url, org)
    }
}

/// JWKS cache plus run-token verification (§7.1).
///
/// Each external issuer keeps one JWKS document. An unknown `kid` refreshes it,
/// but never more often than [`MIN_JWKS_REFRESH`].
pub struct Authenticator {
    http: reqwest::Client,
    run_issuer: RunTokenVerifier,
    cache: Mutex<HashMap<String, CachedJwks>>,
    now: fn() -> DateTime<Utc>,
}

struct CachedJwks {
    keys: Jwks,
    fetched_at: DateTime<Utc>,
}

impl Authenticator {
    /// Builds an authenticator. `run_issuer` verifies Daimyo-issued run tokens locally.
    pub fn new(http: reqwest::Client, run_issuer: RunTokenVerifier) -> Self {
        Self {
            http,
            run_issuer,
            cache: Mutex::new(HashMap::new()),
            now: Utc::now,
        }
    }

    /// Authenticates `bearer` for `org` against `issuers`, or as a run token.
    ///
    /// `issuers` is the org's configured list (`Org.spec.issuers`); this method
    /// does not read the database itself. Issuer URLs compare equal ignoring a
    /// trailing slash (see [`issuer_eq`]): some providers (e.g. GitLab) emit
    /// an `iss` without one while [`Url`] parsing renders one.
    pub async fn authenticate(
        &self,
        org: &OrgName,
        issuers: &[IssuerConfig],
        bearer: &str,
    ) -> Result<Principal, AuthError> {
        let claims = jwt::unverified_claims(bearer)?;
        let iss = claims
            .get("iss")
            .and_then(Value::as_str)
            .ok_or(AuthError::InvalidClaims)?;
        if issuer_eq(iss, self.run_issuer.issuer_url(org).as_str()) {
            return self.verify_run(org, bearer);
        }
        let issuer = issuers
            .iter()
            .find(|issuer| issuer_eq(issuer.issuer.as_str(), iss))
            .ok_or(AuthError::UntrustedIssuer)?;
        self.verify_external(org, issuer, bearer).await
    }

    async fn verify_external(
        &self,
        org: &OrgName,
        issuer: &IssuerConfig,
        bearer: &str,
    ) -> Result<Principal, AuthError> {
        let kid = jwt::unverified_kid(bearer)?.ok_or(AuthError::UnknownKey)?;
        let keys = self.keys_for(issuer, &kid).await?;
        let key = keys.find(&kid).ok_or(AuthError::UnknownKey)?;
        let claims: Value =
            jwt::verify_es256(bearer, key, &issuer.audiences, Some(issuer.issuer.as_str()))?;
        map_external(org, issuer, &claims)
    }

    fn verify_run(&self, org: &OrgName, bearer: &str) -> Result<Principal, AuthError> {
        let kid = jwt::unverified_kid(bearer)?.ok_or(AuthError::UnknownKey)?;
        let key = self
            .run_issuer
            .keys
            .find(&kid)
            .ok_or(AuthError::UnknownKey)?;
        let claims: Value = jwt::verify_es256(
            bearer,
            key,
            &["daimyo".to_owned()],
            Some(self.run_issuer.issuer_url(org).as_str()),
        )?;
        let claims: RunTokenClaims =
            serde_json::from_value(claims).map_err(|_| AuthError::InvalidRunToken)?;
        map_run(org, claims)
    }

    async fn keys_for(&self, issuer: &IssuerConfig, kid: &str) -> Result<Jwks, AuthError> {
        let now = (self.now)();
        if let Some(cached) = self.cached(&issuer.jwks_uri)
            && (cached.keys.find(kid).is_some()
                || !jwt::elapsed_at_least(cached.fetched_at, now, MIN_JWKS_REFRESH))
        {
            return Ok(cached.keys);
        }
        let keys = fetch_jwks(&self.http, &issuer.jwks_uri).await?;
        self.store(
            issuer.jwks_uri.clone(),
            CachedJwks {
                keys: keys.clone(),
                fetched_at: now,
            },
        );
        Ok(keys)
    }

    fn cached(&self, issuer: &Url) -> Option<CachedJwks> {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(issuer.as_str())
            .cloned()
    }

    fn store(&self, issuer: Url, cached: CachedJwks) {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(issuer.to_string(), cached);
    }
}

impl std::fmt::Debug for Authenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Authenticator")
            .field("run_issuer", &self.run_issuer.base_url.as_str())
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize)]
struct RunTokenClaims {
    sub: String,
    org: String,
    project: String,
    agent: String,
    revision: String,
    #[serde(default)]
    act: Option<Actor>,
}

fn map_external(
    org: &OrgName,
    issuer: &IssuerConfig,
    claims: &Value,
) -> Result<Principal, AuthError> {
    let id = claims
        .get(&issuer.principal_claim)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or(AuthError::InvalidClaims)?;
    if issuer.is_user() {
        if let Some(rest) = id.strip_prefix("user:") {
            return Ok(Principal::User {
                org: org.clone(),
                id: rest.to_owned(),
                groups: groups(claims, issuer.groups_claim.as_deref()),
            });
        }
        return Ok(Principal::User {
            org: org.clone(),
            id: id.to_owned(),
            groups: groups(claims, issuer.groups_claim.as_deref()),
        });
    }
    let prefixed = if id.starts_with(&issuer.principal_prefix) {
        id.to_owned()
    } else {
        format!("{}{id}", issuer.principal_prefix)
    };
    Ok(Principal::Service {
        org: org.clone(),
        id: prefixed,
    })
}

fn groups(claims: &Value, claim: Option<&str>) -> Vec<String> {
    let Some(claim) = claim else {
        return Vec::new();
    };
    claims
        .get(claim)
        .and_then(Value::as_array)
        .map(|groups| {
            groups
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn map_run(org: &OrgName, claims: RunTokenClaims) -> Result<Principal, AuthError> {
    if claims.org != org.as_str() {
        return Err(AuthError::InvalidRunToken);
    }
    let expected = format!("run:{}/{}/{}/", claims.org, claims.project, claims.agent);
    let run_id = claims
        .sub
        .strip_prefix(&expected)
        .ok_or(AuthError::InvalidRunToken)?;
    Ok(Principal::Run {
        org: org.clone(),
        project: ProjectName::new(&claims.project).map_err(|_| AuthError::InvalidRunToken)?,
        agent: AgentName::new(&claims.agent).map_err(|_| AuthError::InvalidRunToken)?,
        run: RunId::new(run_id).map_err(|_| AuthError::InvalidRunToken)?,
        revision: RevisionId::new(&claims.revision).map_err(|_| AuthError::InvalidRunToken)?,
        act: claims.act,
    })
}

fn issuer_url(base: &Url, org: &OrgName) -> Url {
    let mut base = base.clone();
    if !base.path().ends_with('/') {
        base.set_path(&format!("{}/", base.path()));
    }
    base.join(&format!("orgs/{org}"))
        .expect("org name is a valid URL path segment")
}

async fn fetch_jwks(http: &reqwest::Client, jwks_uri: &Url) -> Result<Jwks, AuthError> {
    let response = http
        .get(jwks_uri.clone())
        .send()
        .await
        .map_err(|err| AuthError::JwksUnavailable(err.to_string()))?;
    if !response.status().is_success() {
        return Err(AuthError::JwksUnavailable(format!(
            "jwks {} responded {}",
            response.url(),
            response.status()
        )));
    }
    let body: Value = response
        .json()
        .await
        .map_err(|err| AuthError::JwksUnavailable(err.to_string()))?;
    Jwks::from_value(&body).map_err(|err| AuthError::JwksUnavailable(err.to_string()))
}

impl Clone for CachedJwks {
    fn clone(&self) -> Self {
        Self {
            keys: self.keys.clone(),
            fetched_at: self.fetched_at,
        }
    }
}
