//! Inbound bearer authentication (§7.1, P1).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::{Actor, Principal};
use jsonwebtoken::jwk::{Jwk, JwkSet, PublicKeyUse};
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::error::AuthError;
use crate::jwk::Jwks;
use crate::jwt;
use crate::jwt::issuer_eq;
use crate::signer::Signer;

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
    /// Exact or glob claim values the token must carry (`*` and `?` wildcards).
    pub required_claims: Vec<(String, String)>,
    /// Optional claim carrying group names. Absent or non-array claims yield no groups.
    pub groups_claim: Option<String>,
}

impl IssuerConfig {
    /// Whether this issuer's prefix maps to a human user (P1).
    pub fn is_user(&self) -> bool {
        self.principal_prefix == "user:"
    }
}

/// Verifies task tokens against each org's own JWKS, read from the signer.
///
/// Every org has its own issuer and signing key (§7.2), and OpenBao Transit
/// numbers key versions per key, so two orgs routinely publish the same `kid`
/// (`"1"`). Keys are therefore held per org and a token is only ever checked
/// against the keys of the org it is presented for. An org seen for the first
/// time, e.g. one created after boot, is loaded on demand; an unknown `kid`
/// reloads the org's keys, but never more often than [`MIN_JWKS_REFRESH`].
pub struct TaskTokenVerifier {
    /// Issuer base URL; an org's issuer is `<base>/orgs/<org>`.
    pub base_url: Url,
    signer: Arc<dyn Signer>,
    keys: Mutex<HashMap<OrgName, CachedOrgKeys>>,
}

/// One org's task-token keys and when the signer last published them.
#[derive(Clone)]
struct CachedOrgKeys {
    keys: Arc<Jwks>,
    fetched_at: DateTime<Utc>,
}

impl TaskTokenVerifier {
    /// Verifies task tokens for every org under `base_url` with the keys `signer` publishes.
    pub fn new(base_url: Url, signer: Arc<dyn Signer>) -> Self {
        Self {
            base_url,
            signer,
            keys: Mutex::new(HashMap::new()),
        }
    }

    /// The issuer URL Daimyo publishes for `org`.
    pub fn issuer_url(&self, org: &OrgName) -> Url {
        issuer_url(&self.base_url, org)
    }

    /// Loads `org`'s keys from the signer now, replacing any cached set.
    pub async fn load(&self, org: &OrgName) -> Result<(), AuthError> {
        self.fetch(org, Utc::now()).await.map(drop)
    }

    /// `org`'s keys, reloaded from the signer when the org is not cached yet,
    /// or when `kid` is unknown and the last load is at least
    /// [`MIN_JWKS_REFRESH`] old.
    async fn keys_for(
        &self,
        org: &OrgName,
        kid: &str,
        now: DateTime<Utc>,
    ) -> Result<Arc<Jwks>, AuthError> {
        if let Some(cached) = self.cached(org)
            && (cached.keys.find(kid).is_some()
                || !jwt::elapsed_at_least(cached.fetched_at, now, MIN_JWKS_REFRESH))
        {
            return Ok(cached.keys);
        }
        self.fetch(org, now).await
    }

    async fn fetch(&self, org: &OrgName, now: DateTime<Utc>) -> Result<Arc<Jwks>, AuthError> {
        let document = self
            .signer
            .jwks(org)
            .await
            .map_err(|err| AuthError::JwksUnavailable(err.to_string()))?;
        let keys = Arc::new(
            Jwks::from_value(&document)
                .map_err(|err| AuthError::JwksUnavailable(err.to_string()))?,
        );
        self.keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                org.clone(),
                CachedOrgKeys {
                    keys: keys.clone(),
                    fetched_at: now,
                },
            );
        Ok(keys)
    }

    fn cached(&self, org: &OrgName) -> Option<CachedOrgKeys> {
        self.keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(org)
            .cloned()
    }
}

impl std::fmt::Debug for TaskTokenVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskTokenVerifier")
            .field("base_url", &self.base_url.as_str())
            .finish_non_exhaustive()
    }
}

/// JWKS cache plus task-token verification (§7.1).
///
/// Each external issuer keeps one JWKS document, and each org its own task
/// key set. An unknown `kid` refreshes the set, but never more often than
/// [`MIN_JWKS_REFRESH`].
pub struct Authenticator {
    http: reqwest::Client,
    task_issuer: TaskTokenVerifier,
    cache: Mutex<HashMap<String, CachedJwks>>,
    now: fn() -> DateTime<Utc>,
}

/// An external issuer's signing keys, parsed by `jsonwebtoken` so any
/// asymmetric key type (RSA, EC, OKP) verifies.
struct CachedJwks {
    keys: JwkSet,
    fetched_at: DateTime<Utc>,
}

impl Authenticator {
    /// Builds an authenticator. `task_issuer` verifies Daimyo-issued task tokens locally.
    pub fn new(http: reqwest::Client, task_issuer: TaskTokenVerifier) -> Self {
        Self {
            http,
            task_issuer,
            cache: Mutex::new(HashMap::new()),
            now: Utc::now,
        }
    }

    /// Authenticates `bearer` for `org` against `issuers`, or as a task token.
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
        if issuer_eq(iss, self.task_issuer.issuer_url(org).as_str()) {
            return self.verify_task(org, bearer).await;
        }
        let mut matching = issuers
            .iter()
            .filter(|issuer| issuer_eq(issuer.issuer.as_str(), iss));
        let first = matching.next().ok_or(AuthError::UntrustedIssuer)?;
        // One issuer URL may appear several times with different claim
        // mappings (e.g. a shared GitLab issuer scoped per namespace by
        // `requiredClaims`): the token authenticates when ANY entry accepts
        // it. Failures fall through to the next entry; when none accepts,
        // the first error reports.
        let mut error = match self.verify_external(org, first, bearer).await {
            Ok(principal) => return Ok(principal),
            Err(error) => error,
        };
        for issuer in matching {
            match self.verify_external(org, issuer, bearer).await {
                Ok(principal) => return Ok(principal),
                Err(next) => error = next,
            }
        }
        // The last entry's error reports: later entries override earlier ones,
        // so their verdict describes the token best.
        Err(error)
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
            jwt::verify_jwk(bearer, key, &issuer.audiences, Some(issuer.issuer.as_str()))?;
        check_required_claims(&claims, &issuer.required_claims)?;
        map_external(org, issuer, &claims)
    }

    /// Verifies a task token with `org`'s keys only: a `kid` another org
    /// publishes never matches, even when the two orgs share the same `kid`.
    async fn verify_task(&self, org: &OrgName, bearer: &str) -> Result<Principal, AuthError> {
        let kid = jwt::unverified_kid(bearer)?.ok_or(AuthError::UnknownKey)?;
        let keys = self.task_issuer.keys_for(org, &kid, (self.now)()).await?;
        let key = keys.find(&kid).ok_or(AuthError::UnknownKey)?;
        let claims: Value = jwt::verify_es256(
            bearer,
            key,
            &["daimyo".to_owned()],
            Some(self.task_issuer.issuer_url(org).as_str()),
        )?;
        let claims: TaskTokenClaims =
            serde_json::from_value(claims).map_err(|_| AuthError::InvalidTaskToken)?;
        map_task(org, claims)
    }

    async fn keys_for(&self, issuer: &IssuerConfig, kid: &str) -> Result<JwkSet, AuthError> {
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
            .field("task_issuer", &self.task_issuer.base_url.as_str())
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize)]
struct TaskTokenClaims {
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

/// Every `required_claims` entry must match the token's claim value.
///
/// A pattern without wildcards requires an exact match; `*` matches any task
/// of characters and `?` any single character, so one shared issuer (e.g.
/// GitLab) can be scoped per org (`namespace_path: "seven30*"`). A missing
/// or non-string claim, or a value the pattern does not match, rejects the
/// token as if the issuer were untrusted.
fn check_required_claims(claims: &Value, required: &[(String, String)]) -> Result<(), AuthError> {
    for (claim, pattern) in required {
        let value = claims
            .get(claim)
            .and_then(Value::as_str)
            .ok_or(AuthError::UntrustedIssuer)?;
        if !glob_match(pattern, value) {
            return Err(AuthError::UntrustedIssuer);
        }
    }
    Ok(())
}

/// `*` matches any (possibly empty) task, `?` any single character.
fn glob_match(pattern: &str, value: &str) -> bool {
    fn go(pat: &[u8], val: &[u8]) -> bool {
        if pat.is_empty() {
            return val.is_empty();
        }
        match pat[0] {
            b'*' => {
                // Collapse tasks of `*`: one star already matches everything.
                let mut rest = &pat[1..];
                while rest.first() == Some(&b'*') {
                    rest = &rest[1..];
                }
                (0..=val.len()).any(|i| go(rest, &val[i..]))
            }
            b'?' => !val.is_empty() && go(&pat[1..], &val[1..]),
            _ => {
                if val.is_empty() || pat[0] != val[0] {
                    return false;
                }
                go(&pat[1..], &val[1..])
            }
        }
    }
    go(pattern.as_bytes(), value.as_bytes())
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

fn map_task(org: &OrgName, claims: TaskTokenClaims) -> Result<Principal, AuthError> {
    if claims.org != org.as_str() {
        return Err(AuthError::InvalidTaskToken);
    }
    let expected = format!("task:{}/{}/{}/", claims.org, claims.project, claims.agent);
    let task_id = claims
        .sub
        .strip_prefix(&expected)
        .ok_or(AuthError::InvalidTaskToken)?;
    Ok(Principal::Task {
        org: org.clone(),
        project: ProjectName::new(&claims.project).map_err(|_| AuthError::InvalidTaskToken)?,
        agent: AgentName::new(&claims.agent).map_err(|_| AuthError::InvalidTaskToken)?,
        task: TaskId::new(task_id).map_err(|_| AuthError::InvalidTaskToken)?,
        revision: RevisionId::new(&claims.revision).map_err(|_| AuthError::InvalidTaskToken)?,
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

/// Fetches an issuer's JWKS, keeping signing keys only. Keys this library
/// cannot parse (e.g. Keycloak's `RSA-OAEP` encryption key with an unknown
/// `alg`) are skipped rather than failing the whole set.
async fn fetch_jwks(http: &reqwest::Client, jwks_uri: &Url) -> Result<JwkSet, AuthError> {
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
    let Some(keys) = body.get("keys").and_then(Value::as_array) else {
        return Err(AuthError::JwksUnavailable(format!(
            "jwks {jwks_uri} has no `keys` array"
        )));
    };
    let keys = keys
        .iter()
        .filter_map(|key| serde_json::from_value::<Jwk>(key.clone()).ok())
        .filter(|key| !matches!(key.common.public_key_use, Some(PublicKeyUse::Encryption)))
        .collect();
    Ok(JwkSet { keys })
}

impl Clone for CachedJwks {
    fn clone(&self) -> Self {
        Self {
            keys: self.keys.clone(),
            fetched_at: self.fetched_at,
        }
    }
}
