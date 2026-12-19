//! Inbound bearer authentication (§7.1, P1).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId};
use daimyo_types::principal::{Actor, Principal};
use daimyo_types::workload::{Workload, WorkloadKind};
use jsonwebtoken::jwk::{Jwk, JwkSet, PublicKeyUse};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::error::AuthError;
use crate::exchange::SubjectToken;
use crate::jwk::Jwks;
use crate::jwt;
use crate::jwt::issuer_eq;
use crate::signer::Signer;

/// Minimum time between two requests for one issuer's keys, whatever their
/// outcome (§7.1).
pub const MIN_JWKS_REFRESH: Duration = Duration::from_secs(30);

/// Longest an issuer's key set is trusted without a refetch, so a key the
/// issuer retires or revokes stops validating within this window.
pub const JWKS_MAX_AGE: Duration = Duration::from_secs(15 * 60);

/// The clock JWKS ages are measured on; `Utc::now` outside tests.
pub(crate) type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// One trusted OIDC issuer from `Org.spec.issuers` (P1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IssuerConfig {
    /// Issuer URL; matched against the token `iss` claim.
    pub issuer: Url,
    /// JWKS document for this issuer. Keys are refetched under the rules of [`KeyCache`].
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
/// against the keys of the org it is presented for.
pub struct TaskTokenVerifier {
    /// Issuer base URL; an org's issuer is `<base>/orgs/<org>`.
    pub base_url: Url,
    signer: Arc<dyn Signer>,
    keys: KeyCache<Jwks>,
}

impl TaskTokenVerifier {
    /// Verifies task tokens for every org under `base_url` with the keys `signer` publishes.
    pub fn new(base_url: Url, signer: Arc<dyn Signer>) -> Self {
        Self {
            base_url,
            signer,
            keys: KeyCache::new(),
        }
    }

    /// The issuer URL Daimyo publishes for `org`.
    pub fn issuer_url(&self, org: &OrgName) -> Url {
        issuer_url(&self.base_url, org)
    }

    /// Loads `org`'s keys from the signer now, replacing any cached set.
    pub async fn load(&self, org: &OrgName) -> Result<(), AuthError> {
        self.keys
            .keys_for(org.as_str(), Need::Reload, Utc::now(), || self.fetch(org))
            .await
            .map(drop)
    }

    /// `org`'s keys for a token that needs `need`.
    async fn keys_for(
        &self,
        org: &OrgName,
        need: Need<'_>,
        now: DateTime<Utc>,
    ) -> Result<Arc<Jwks>, AuthError> {
        self.keys
            .keys_for(org.as_str(), need, now, || self.fetch(org))
            .await
    }

    async fn fetch(&self, org: &OrgName) -> Result<Jwks, AuthError> {
        let document = self
            .signer
            .jwks(org)
            .await
            .map_err(|err| AuthError::JwksUnavailable(err.to_string()))?;
        Jwks::from_value(&document).map_err(|err| AuthError::JwksUnavailable(err.to_string()))
    }

    /// Verifies `bearer` with `org`'s key `kid` from `keys`. `audiences` of
    /// `None` accepts any `aud`: a token presented for exchange is addressed
    /// to the service presenting it (§7.6).
    fn verify_claims(
        &self,
        org: &OrgName,
        keys: &Jwks,
        kid: &str,
        bearer: &str,
        audiences: Option<&[String]>,
    ) -> Result<Value, AuthError> {
        let key = keys.find(kid).ok_or(AuthError::UnknownKey)?;
        let issuer = self.issuer_url(org);
        match audiences {
            Some(audiences) => jwt::verify_es256(bearer, key, audiences, Some(issuer.as_str())),
            None => jwt::verify_es256_any_audience(bearer, key, Some(issuer.as_str())),
        }
    }
}

impl std::fmt::Debug for TaskTokenVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskTokenVerifier")
            .field("base_url", &self.base_url.as_str())
            .finish_non_exhaustive()
    }
}

/// What a token needs from its issuer's key set.
#[derive(Clone, Copy)]
enum Need<'a> {
    /// The key with this `kid` must be present.
    Kid(&'a str),
    /// The key behind a known `kid` failed its signature. The issuer may have
    /// replaced that key under the same `kid`, so the set is refetched when the
    /// rate limit allows.
    Refresh,
    /// The set is loaded whatever the rate limit says (startup).
    Reload,
}

/// A key set the cache can search by `kid`.
trait KeySet {
    fn has_kid(&self, kid: &str) -> bool;
}

impl KeySet for JwkSet {
    fn has_kid(&self, kid: &str) -> bool {
        self.find(kid).is_some()
    }
}

impl KeySet for Jwks {
    fn has_kid(&self, kid: &str) -> bool {
        self.find(kid).is_some()
    }
}

/// One issuer's cache entry.
struct Slot<K> {
    /// The last set the issuer published, and when it was fetched. `None`
    /// until a fetch succeeds.
    keys: Option<(Arc<K>, DateTime<Utc>)>,
    /// When the issuer was last asked, successful or not. `None` before the first ask.
    asked_at: Option<DateTime<Utc>>,
}

/// The cache's verdict on one token.
enum Claim<K> {
    /// Verify with these keys; the issuer is not asked.
    Held(Arc<K>),
    /// The caller asks the issuer now. Carries the last set, if any, to fall back on.
    Ask(Option<Arc<K>>),
}

/// Per-issuer key sets with the refresh rules of §7.1:
///
/// - a `kid` the set lacks, or a set older than [`JWKS_MAX_AGE`], triggers a refetch;
/// - a key that fails its signature triggers one refetch ([`Need::Refresh`]);
/// - once a set is held, the issuer is asked at most once per [`MIN_JWKS_REFRESH`],
///   successful or not, so a flood of bad tokens cannot hammer it; an issuer with
///   no set yet is asked on every token, so an org provisioned after boot verifies
///   on its first token;
/// - when a refetch fails, the last set keeps verifying.
struct KeyCache<K> {
    slots: Mutex<HashMap<String, Slot<K>>>,
}

impl<K: KeySet> KeyCache<K> {
    fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
        }
    }

    /// The keys `need` is checked against, asking the issuer through `fetch`
    /// when the rules allow it.
    async fn keys_for<F, Fut>(
        &self,
        id: &str,
        need: Need<'_>,
        now: DateTime<Utc>,
        fetch: F,
    ) -> Result<Arc<K>, AuthError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<K, AuthError>>,
    {
        let previous = match self.claim(id, need, now) {
            Claim::Held(keys) => return Ok(keys),
            Claim::Ask(previous) => previous,
        };
        match fetch().await {
            Ok(keys) => {
                let keys = Arc::new(keys);
                self.with_slot(id, |slot| slot.keys = Some((keys.clone(), now)));
                Ok(keys)
            }
            Err(err) => match previous {
                Some(keys) => {
                    tracing::warn!(issuer = id, error = %err, "JWKS refetch failed; keeping the last keys");
                    Ok(keys)
                }
                None => Err(err),
            },
        }
    }

    /// Decides whether `need` can be met from the cache, and otherwise records
    /// the ask before the caller makes it, so concurrent tokens do not all ask.
    fn claim(&self, id: &str, need: Need<'_>, now: DateTime<Utc>) -> Claim<K> {
        self.with_slot(id, |slot| {
            let limited = slot
                .asked_at
                .is_some_and(|asked| !jwt::elapsed_at_least(asked, now, MIN_JWKS_REFRESH));
            // Nothing held yet: ask, so a provisioning race cannot block a valid token.
            if let Some((keys, fetched_at)) = &slot.keys {
                let usable = match need {
                    Need::Kid(kid) => {
                        limited
                            || (keys.has_kid(kid)
                                && !jwt::elapsed_at_least(*fetched_at, now, JWKS_MAX_AGE))
                    }
                    Need::Refresh => limited,
                    Need::Reload => false,
                };
                if usable {
                    return Claim::Held(keys.clone());
                }
            }
            let previous = slot.keys.as_ref().map(|(keys, _)| keys.clone());
            slot.asked_at = Some(now);
            Claim::Ask(previous)
        })
    }

    fn with_slot<R>(&self, id: &str, f: impl FnOnce(&mut Slot<K>) -> R) -> R {
        let mut slots = self.slots.lock();
        f(slots.entry(id.to_owned()).or_insert(Slot {
            keys: None,
            asked_at: None,
        }))
    }
}

/// JWKS cache plus task-token verification (§7.1).
///
/// Each external issuer keeps one JWKS document, and each org its own task
/// key set; both follow the rules of [`KeyCache`].
pub struct Authenticator {
    http: reqwest::Client,
    task_issuer: TaskTokenVerifier,
    external: KeyCache<JwkSet>,
    clock: Clock,
}

impl Authenticator {
    /// Builds an authenticator. `task_issuer` verifies Daimyo-issued task tokens locally.
    pub fn new(http: reqwest::Client, task_issuer: TaskTokenVerifier) -> Self {
        Self {
            http,
            task_issuer,
            external: KeyCache::new(),
            clock: Arc::new(Utc::now),
        }
    }

    /// Builds an authenticator whose clock the caller controls.
    #[cfg(test)]
    pub(crate) fn with_clock(
        http: reqwest::Client,
        task_issuer: TaskTokenVerifier,
        clock: Clock,
    ) -> Self {
        Self {
            http,
            task_issuer,
            external: KeyCache::new(),
            clock,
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
        let keys = self.external_keys(issuer, Need::Kid(&kid)).await?;
        let claims = match verify_external_claims(&keys, &kid, bearer, issuer) {
            // The key behind a known `kid` no longer verifies: the issuer may
            // have replaced it under the same `kid`. One rate-limited refetch decides.
            Err(AuthError::BadSignature) => {
                let keys = self.external_keys(issuer, Need::Refresh).await?;
                verify_external_claims(&keys, &kid, bearer, issuer)?
            }
            verdict => verdict?,
        };
        check_required_claims(&claims, &issuer.required_claims)?;
        map_external(org, issuer, &claims)
    }

    /// Verifies a task token with `org`'s keys only: a `kid` another org
    /// publishes never matches, even when the two orgs share the same `kid`.
    async fn verify_task(&self, org: &OrgName, bearer: &str) -> Result<Principal, AuthError> {
        let claims = self
            .task_claims(org, bearer, Some(&["daimyo".to_owned()]))
            .await?;
        let claims: TaskTokenClaims =
            serde_json::from_value(claims).map_err(|_| AuthError::InvalidTaskToken)?;
        map_task(org, claims)
    }

    /// Verifies a workload token `org` issued, presented as the subject of a
    /// token exchange (§7.6).
    ///
    /// The token is checked against `org`'s keys only, like a bearer task
    /// token, but whatever audience it is addressed to: the caller holds it
    /// because it is that audience. A token of another issuer never reaches
    /// the org's keys. A token carrying a `purpose` claim is refused, and so
    /// is one at or past its `exp`, without leeway.
    pub async fn verify_subject_token(
        &self,
        org: &OrgName,
        token: &str,
    ) -> Result<SubjectToken, AuthError> {
        let unverified = jwt::unverified_claims(token)?;
        let iss = unverified
            .get("iss")
            .and_then(Value::as_str)
            .ok_or(AuthError::InvalidClaims)?;
        if !issuer_eq(iss, self.task_issuer.issuer_url(org).as_str()) {
            return Err(AuthError::UntrustedIssuer);
        }
        let claims = self.task_claims(org, token, None).await?;
        SubjectToken::from_verified(org, claims, (self.clock)())
    }

    /// Verifies an exec-scoped git proxy token (§10.3).
    ///
    /// The org is read from the token's own `org` claim, then everything is
    /// checked against that org alone: `iss` must be the org's issuer, the
    /// signature must verify with one of the org's keys, `aud` must be
    /// [`crate::GIT_PROXY_AUDIENCE`], `purpose` must be
    /// [`crate::GIT_PROXY_PURPOSE`], `exp` must be in the future (no leeway)
    /// and the claims must name a task or session of the org. A forged `org`
    /// claim only selects keys that cannot verify the signature.
    pub async fn verify_git_proxy_token(
        &self,
        token: &str,
    ) -> Result<crate::GitProxyIdentity, AuthError> {
        let unverified = jwt::unverified_claims(token)?;
        let org = unverified
            .get("org")
            .and_then(Value::as_str)
            .and_then(|org| OrgName::new(org).ok())
            .ok_or(AuthError::InvalidClaims)?;
        let iss = unverified
            .get("iss")
            .and_then(Value::as_str)
            .ok_or(AuthError::InvalidClaims)?;
        if !issuer_eq(iss, self.task_issuer.issuer_url(&org).as_str()) {
            return Err(AuthError::UntrustedIssuer);
        }
        let claims = self
            .task_claims(&org, token, Some(&[crate::GIT_PROXY_AUDIENCE.to_owned()]))
            .await?;
        crate::git_proxy::identity_from_verified(&org, claims, (self.clock)())
    }

    /// The verified claims of a token signed with one of `org`'s keys.
    /// `audiences` of `None` accepts any `aud`.
    async fn task_claims(
        &self,
        org: &OrgName,
        bearer: &str,
        audiences: Option<&[String]>,
    ) -> Result<Value, AuthError> {
        let kid = jwt::unverified_kid(bearer)?.ok_or(AuthError::UnknownKey)?;
        let keys = self
            .task_issuer
            .keys_for(org, Need::Kid(&kid), (self.clock)())
            .await?;
        match self
            .task_issuer
            .verify_claims(org, &keys, &kid, bearer, audiences)
        {
            Err(AuthError::BadSignature) => {
                let keys = self
                    .task_issuer
                    .keys_for(org, Need::Refresh, (self.clock)())
                    .await?;
                self.task_issuer
                    .verify_claims(org, &keys, &kid, bearer, audiences)
            }
            verdict => verdict,
        }
    }

    async fn external_keys(
        &self,
        issuer: &IssuerConfig,
        need: Need<'_>,
    ) -> Result<Arc<JwkSet>, AuthError> {
        self.external
            .keys_for(issuer.jwks_uri.as_str(), need, (self.clock)(), || {
                fetch_jwks(&self.http, &issuer.jwks_uri)
            })
            .await
    }
}

impl std::fmt::Debug for Authenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Authenticator")
            .field("task_issuer", &self.task_issuer.base_url.as_str())
            .finish()
    }
}

/// Verifies `bearer` against the key `kid` of `keys` and the issuer's checks.
fn verify_external_claims(
    keys: &JwkSet,
    kid: &str,
    bearer: &str,
    issuer: &IssuerConfig,
) -> Result<Value, AuthError> {
    let key = keys.find(kid).ok_or(AuthError::UnknownKey)?;
    jwt::verify_jwk(bearer, key, &issuer.audiences, Some(issuer.issuer.as_str()))
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct TaskTokenClaims {
    sub: String,
    org: String,
    project: String,
    agent: String,
    revision: String,
    #[serde(default)]
    trust: daimyo_types::crd::AgentTrust,
    #[serde(default)]
    act: Option<Actor>,
    #[serde(default)]
    swarm_id: Option<String>,
    #[serde(default)]
    swarm_alias: Option<String>,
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
    // `user:`, `task:`, and `session:` are reserved principal namespaces. A
    // service issuer must never mint a `sub` that collides with a human user
    // or a Daimyo-issued workload token (SPEC-0005 Stage 0).
    if prefixed.starts_with("user:")
        || prefixed.starts_with("task:")
        || prefixed.starts_with("session:")
    {
        return Err(AuthError::InvalidClaims);
    }
    Ok(Principal::Service {
        org: org.clone(),
        id: prefixed,
    })
}

/// Every `required_claims` entry must match the token's claim value.
///
/// A pattern without wildcards requires an exact match; `*` matches any task
/// of characters and `?` any single character, so one shared issuer (e.g.
/// GitLab) can be scoped per org (`namespace_path: "seven30*"`). When the
/// claim is an array of strings (e.g. `groups`), the entry matches if ANY
/// element matches the pattern. A missing claim, a claim that is neither a
/// string nor an array of strings, or a value the pattern does not match,
/// rejects the token as if the issuer were untrusted.
fn check_required_claims(claims: &Value, required: &[(String, String)]) -> Result<(), AuthError> {
    for (claim, pattern) in required {
        let matched = match claims.get(claim).ok_or(AuthError::UntrustedIssuer)? {
            Value::String(value) => glob_match(pattern, value),
            Value::Array(values) => {
                let strings = values
                    .iter()
                    .map(Value::as_str)
                    .collect::<Option<Vec<_>>>()
                    .ok_or(AuthError::UntrustedIssuer)?;
                strings.into_iter().any(|value| glob_match(pattern, value))
            }
            _ => return Err(AuthError::UntrustedIssuer),
        };
        if !matched {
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

pub(crate) fn map_task(org: &OrgName, claims: TaskTokenClaims) -> Result<Principal, AuthError> {
    if claims.org != org.as_str() {
        return Err(AuthError::InvalidTaskToken);
    }
    let (kind, id) = task_workload(&claims).ok_or(AuthError::InvalidTaskToken)?;
    let workload = Workload::from_kind(kind, id).map_err(|_| AuthError::InvalidTaskToken)?;
    let swarm = match (claims.swarm_id, claims.swarm_alias) {
        (Some(swarm_id), Some(alias)) => {
            let id = daimyo_types::ids::SwarmId::new(swarm_id)
                .map_err(|_| AuthError::InvalidTaskToken)?;
            daimyo_types::swarm::validate_swarm_alias(&alias)
                .map_err(|_| AuthError::InvalidTaskToken)?;
            Some(daimyo_types::swarm::SwarmIdentity { id, alias })
        }
        (None, None) => None,
        _ => return Err(AuthError::InvalidTaskToken),
    };
    Ok(Principal::Workload {
        trust: claims.trust,
        org: org.clone(),
        project: ProjectName::new(&claims.project).map_err(|_| AuthError::InvalidTaskToken)?,
        agent: AgentName::new(&claims.agent).map_err(|_| AuthError::InvalidTaskToken)?,
        workload,
        revision: RevisionId::new(&claims.revision).map_err(|_| AuthError::InvalidTaskToken)?,
        act: claims.act,
        swarm,
    })
}

/// The workload kind and bare id a task token's `sub` names: `task:` for a
/// one-shot task, `session:` for a session pod. Nothing else is accepted.
fn task_workload(claims: &TaskTokenClaims) -> Option<(WorkloadKind, &str)> {
    let rest = format!("{}/{}/{}/", claims.org, claims.project, claims.agent);
    if let Some(id) = claims.sub.strip_prefix(&format!("task:{rest}")) {
        return Some((WorkloadKind::Task, id));
    }
    if let Some(id) = claims.sub.strip_prefix(&format!("session:{rest}")) {
        return Some((WorkloadKind::Session, id));
    }
    None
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

#[cfg(test)]
mod stage0_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn service_issuer_rejects_reserved_prefixes() {
        let org = OrgName::new("acme").unwrap();
        let issuer = IssuerConfig {
            issuer: Url::parse("https://idp.example.com").unwrap(),
            jwks_uri: Url::parse("https://idp.example.com/jwks.json").unwrap(),
            audiences: vec!["daimyo".into()],
            principal_claim: "sub".into(),
            principal_prefix: String::new(),
            required_claims: Vec::new(),
            groups_claim: None,
        };
        for reserved in [
            "user:alice",
            "task:acme/p/a/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "session:acme/p/a/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
        ] {
            let err = map_external(&org, &issuer, &json!({ "sub": reserved })).unwrap_err();
            assert!(matches!(err, AuthError::InvalidClaims), "for {reserved}");
        }
        let ok = map_external(&org, &issuer, &json!({ "sub": "service:metatron" })).unwrap();
        assert_eq!(ok.sub(), "service:metatron");
    }
}
