//! Per-org task-token issuer (§7.2, §7.3).

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use daimyo_types::crd::TokenExchangeRule;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId};
use daimyo_types::principal::Actor;
use daimyo_types::task::TriggerInfo;
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::error::{ExchangeError, IssueError};
use crate::exchange::{
    EXCHANGED_TOKEN_TTL_SECONDS, ExchangedToken, SubjectToken, TOKEN_EXCHANGE_GRANT_TYPE,
    exchange_permitted,
};
use crate::git_proxy::{GIT_PROXY_AUDIENCE, GIT_PROXY_PURPOSE, GitFenceClaim, GitProxyExtra};
use crate::signer::Signer;
use daimyo_types::principal::Principal;

/// The `purpose` claim carried by every 0-LLM workflow/machine `call` token.
///
/// Carrying a non-empty `purpose` ensures Daimyo's own API and token-exchange
/// endpoints refuse the token (`AuthError::PurposeBound`), while external
/// receivers (such as Cicada's `/v4/effects/*`) can distinguish deterministic
/// control-plane calls from LLM pod task tokens.
pub const CALL_TOKEN_PURPOSE: &str = "call";

/// Claims carried by a short-lived 0-LLM workflow or machine `call` token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallTokenClaims {
    /// Subject naming the caller (`workflow:<org>/<project>/<workflow>/<run>`,
    /// `swarm:<org>/<project>/<agent>/<swarm>`, or
    /// `session:<org>/<project>/<agent>/<session>`).
    pub sub: String,
    /// Organization whose signing key and issuer URL mint the token.
    pub org: OrgName,
    /// Project the workflow or machine belongs to.
    pub project: ProjectName,
    /// Workflow name (for workflow runs) or agent name (for machine hosts).
    pub caller: String,
    /// Bare workflow run id, swarm id, or session id.
    pub run: String,
    /// Target audience declared on the grant (`auth.taskToken.audience`).
    pub aud: String,
    /// Absolute expiry for the call.
    pub exp: DateTime<Utc>,
    /// Optional swarm id when the call originates from a swarm or swarm member.
    pub swarm_id: Option<String>,
}

/// Unit for a gateway allowance cap.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllowanceUnit {
    /// US dollars.
    Usd,
}

/// Spend cap carried inside a gateway allowance claim.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AllowanceCap {
    /// Cap unit (`"usd"`).
    pub unit: AllowanceUnit,
    /// Positive finite cap amount.
    pub amount: f64,
}

/// Spend allowance claim carried by a gateway model grant token.
///
/// `id`, `domain`, and `exp` stay stable across token renewals so re-issue
/// never refills spend. `exp` is Unix seconds at the owning task deadline or
/// stored session `expires_at` plus grant grace, independent of token `exp`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AllowanceClaim {
    /// Stable non-empty allowance identifier derived from org, owning task or
    /// session, and grant name.
    pub id: String,
    /// Spend cap for the allowance.
    pub cap: AllowanceCap,
    /// Absolute allowance expiry in Unix seconds.
    pub exp: u64,
    /// Server-configured funding domain.
    pub domain: String,
}

impl AllowanceClaim {
    fn is_valid(&self) -> bool {
        !self.id.is_empty()
            && !self.domain.is_empty()
            && self.cap.amount.is_finite()
            && self.cap.amount > 0.0
    }
}

/// Claims carried by a task token (§7.2).
///
/// `exp` is the task deadline plus five minutes. The issuer stores the instant
/// it is given and does not add the grace period itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskClaims {
    /// Trust boundary pinned to the workload's revision.
    #[serde(default)]
    pub trust: daimyo_types::crd::AgentTrust,
    /// The workload being identified: a task or a session.
    pub workload: Workload,
    /// Organization that owns the workload.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent the workload executes.
    pub agent: AgentName,
    /// Revision the workload pins.
    pub revision: RevisionId,
    /// Operation the workload executes.
    pub operation: OperationName,
    /// Who started the task.
    pub trigger: TriggerInfo,
    /// One destination. Daimyo API calls use `daimyo`.
    pub aud: String,
    /// Absolute expiry, already including the five minute grace.
    pub exp: DateTime<Utc>,
    /// RFC 8693 delegation chain (§7.3).
    pub act: Option<Actor>,
    /// Optional signed swarm membership carried as `swarm_id` and `swarm_alias` (SPEC-0005).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<daimyo_types::swarm::SwarmIdentity>,
}

/// Issues ES256 task tokens and serves one discovery document per org (§7.2).
pub struct TaskTokenIssuer {
    base_url: Url,
    signer: Arc<dyn Signer>,
}

impl TaskTokenIssuer {
    /// Issues tokens whose issuer URL is `<base_url>/orgs/<org>`.
    pub fn new(base_url: Url, signer: Arc<dyn Signer>) -> Self {
        Self { base_url, signer }
    }

    /// Signs `claims` and returns the compact JWT.
    pub async fn issue(&self, claims: TaskClaims) -> Result<String, IssueError> {
        self.issue_with_options(claims, None, None).await
    }

    /// Signs `claims` with a spend `allowance` claim for a gateway model grant.
    ///
    /// Fails closed when `id` or `domain` is empty or `cap.amount` is not
    /// finite and positive.
    pub async fn issue_with_allowance(
        &self,
        claims: TaskClaims,
        allowance: AllowanceClaim,
    ) -> Result<String, IssueError> {
        if !allowance.is_valid() {
            return Err(IssueError::Encode);
        }
        self.issue_with_options(claims, None, Some(&allowance))
            .await
    }

    /// Signs a Deskplane release-only token, never a renewed runtime capability.
    pub async fn issue_deskplane_release(
        &self,
        mut claims: TaskClaims,
    ) -> Result<String, IssueError> {
        claims.aud = "deskplane".into();
        self.issue_with_options(claims, Some("deskplane-release"), None)
            .await
    }

    /// Signs a short-lived purpose-bound token for a 0-LLM workflow or machine
    /// `call` step.
    pub async fn issue_call_token(&self, claims: CallTokenClaims) -> Result<String, IssueError> {
        let kid = self
            .signer
            .kid(&claims.org)
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))?;
        let issuer = self.issuer_url(&claims.org);
        let registered = CallJwtClaims {
            iss: issuer.as_str(),
            sub: &claims.sub,
            aud: &claims.aud,
            purpose: CALL_TOKEN_PURPOSE,
            exp: u64::try_from(claims.exp.timestamp()).unwrap_or(0),
            iat: u64::try_from(Utc::now().timestamp()).unwrap_or(0),
            org: claims.org.as_str(),
            project: claims.project.as_str(),
            caller: &claims.caller,
            run: &claims.run,
            swarm_id: claims.swarm_id.as_deref(),
        };
        let payload = serde_json::to_vec(&registered).map_err(|_| IssueError::Encode)?;
        self.sign(&claims.org, &kid, &payload).await
    }

    async fn issue_with_options(
        &self,
        claims: TaskClaims,
        purpose: Option<&str>,
        allowance: Option<&AllowanceClaim>,
    ) -> Result<String, IssueError> {
        let kid = self
            .signer
            .kid(&claims.org)
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))?;
        let issuer = self.issuer_url(&claims.org);
        let mut registered = TokenClaims::new(issuer.as_str(), &claims);
        registered.purpose = purpose;
        registered.allowance = allowance;
        let payload = serde_json::to_vec(&registered).map_err(|_| IssueError::Encode)?;
        self.sign(&claims.org, &kid, &payload).await
    }

    /// Signs an exec-scoped git proxy token for `principal` (§10.3): the
    /// workload's identity claims, `aud` [`GIT_PROXY_AUDIENCE`], `purpose`
    /// [`GIT_PROXY_PURPOSE`], the `sandbox` and `exec` it was minted for
    /// (`jti` is the exec id), an optional lease `fence`, and `exp`.
    ///
    /// Refused for a user or service principal, which has no workload grants.
    pub async fn issue_git_proxy(
        &self,
        principal: &Principal,
        sandbox: &str,
        exec: &str,
        fence: Option<GitFenceClaim>,
        exp: DateTime<Utc>,
    ) -> Result<String, IssueError> {
        self.issue_git_proxy_claims(
            principal,
            sandbox,
            exec,
            GitProxyExtraFences {
                fence,
                held_fences: Vec::new(),
                lease_required: false,
            },
            exp,
        )
        .await
    }

    /// [`Self::issue_git_proxy`] for an exec fenced by the leases the server
    /// found `principal` holding (`held_fences`; a swarm sandbox call):
    /// every push needs each still held, and with none every push is
    /// refused. Fetches are never fenced.
    pub async fn issue_git_proxy_held(
        &self,
        principal: &Principal,
        sandbox: &str,
        exec: &str,
        held_fences: Vec<GitFenceClaim>,
        exp: DateTime<Utc>,
    ) -> Result<String, IssueError> {
        self.issue_git_proxy_claims(
            principal,
            sandbox,
            exec,
            GitProxyExtraFences {
                fence: None,
                held_fences,
                lease_required: true,
            },
            exp,
        )
        .await
    }

    async fn issue_git_proxy_claims(
        &self,
        principal: &Principal,
        sandbox: &str,
        exec: &str,
        fences: GitProxyExtraFences,
        exp: DateTime<Utc>,
    ) -> Result<String, IssueError> {
        let Principal::Workload {
            trust,
            org,
            project,
            agent,
            workload,
            revision,
            act,
            swarm,
        } = principal
        else {
            return Err(IssueError::NotAWorkload);
        };
        let kid = self
            .signer
            .kid(org)
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))?;
        let issuer = self.issuer_url(org);
        let claims = GitProxyClaims {
            iss: issuer.as_str(),
            sub: principal.sub(),
            aud: GIT_PROXY_AUDIENCE,
            purpose: GIT_PROXY_PURPOSE,
            exp: u64::try_from(exp.timestamp()).unwrap_or(0),
            iat: u64::try_from(Utc::now().timestamp()).unwrap_or(0),
            jti: exec,
            org: org.as_str(),
            project: project.as_str(),
            agent: agent.as_str(),
            run: workload.as_str(),
            revision: revision.as_str(),
            trust: *trust,
            act: act.as_ref(),
            swarm_id: swarm.as_ref().map(|s| s.id.as_str()),
            swarm_alias: swarm.as_ref().map(|s| s.alias.as_str()),
            extra: GitProxyExtra {
                sandbox: sandbox.to_owned(),
                exec: exec.to_owned(),
                fence: fences.fence,
                held_fences: fences.held_fences,
                lease_required: fences.lease_required,
            },
        };
        let payload = serde_json::to_vec(&claims).map_err(|_| IssueError::Encode)?;
        self.sign(org, &kid, &payload).await
    }

    /// Exchanges `subject` for a token of the same workload addressed to
    /// `audience` (RFC 8693, §7.6), when `rules` (the org's
    /// `spec.tokenExchange`) permit it.
    ///
    /// The new token carries the subject token's identity claims verbatim
    /// (`sub`, `org`, `project`, `agent`, `revision`, `operation`, `trust`,
    /// `trigger`, `act`) under this org's issuer, key and `kid`, with `aud`
    /// the requested audience, `iat` = `now` and `exp` the earlier of the
    /// subject token's `exp` and `now` plus [`EXCHANGED_TOKEN_TTL_SECONDS`].
    /// It never carries a `purpose`.
    pub async fn exchange(
        &self,
        subject: &SubjectToken,
        rules: &[TokenExchangeRule],
        audience: &str,
        now: DateTime<Utc>,
    ) -> Result<ExchangedToken, ExchangeError> {
        if !exchange_permitted(rules, subject.audience(), audience) {
            return Err(ExchangeError::NotPermitted);
        }
        let org = subject.principal().org();
        let kid = self
            .signer
            .kid(org)
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))?;
        let iat = now.timestamp();
        let exp = subject
            .expires_at()
            .timestamp()
            .min(iat + EXCHANGED_TOKEN_TTL_SECONDS);
        let issuer = self.issuer_url(org);
        let claims = subject.exchanged_claims(issuer.as_str(), audience, iat, exp);
        let payload = serde_json::to_vec(&claims).map_err(|_| IssueError::Encode)?;
        let token = self.sign(org, &kid, &payload).await?;
        Ok(ExchangedToken {
            token,
            expires_at: DateTime::from_timestamp(exp, 0).ok_or(IssueError::Encode)?,
            expires_in: u64::try_from(exp - iat).unwrap_or(0),
        })
    }

    /// Signs the JSON `payload` for `org` under `kid` and returns the compact JWT.
    async fn sign(&self, org: &OrgName, kid: &str, payload: &[u8]) -> Result<String, IssueError> {
        let header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": kid}))
                .map_err(|_| IssueError::Encode)?,
        );
        let signing_input = format!("{header}.{}", URL_SAFE_NO_PAD.encode(payload));
        let (signed_kid, signature) = self
            .signer
            .sign_es256(org, signing_input.as_bytes())
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))?;
        if signed_kid != kid {
            return Err(IssueError::Signer(
                "signer kid changed while the token was being signed".into(),
            ));
        }
        Ok(format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature)
        ))
    }

    /// `<base_url>/orgs/<org>`, with no trailing slash.
    pub fn issuer_url(&self, org: &OrgName) -> Url {
        let mut url = self.base_url.clone();
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }
        url.join(&format!("orgs/{org}"))
            .expect("org name is a valid URL path segment")
    }

    /// OIDC discovery for `org`: issuer, `jwks_uri`, ES256 response signing,
    /// and the token endpoint with the one grant it serves, token exchange (§7.6).
    pub async fn discovery(&self, org: &OrgName) -> Value {
        let issuer = self.issuer_url(org);
        let base = issuer.as_str().trim_end_matches('/');
        json!({
            "issuer": issuer.as_str(),
            "jwks_uri": format!("{base}/jwks.json"),
            "token_endpoint": format!("{base}/token"),
            "grant_types_supported": [TOKEN_EXCHANGE_GRANT_TYPE],
            "response_types_supported": ["id_token"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["ES256"],
        })
    }

    /// The org's JWKS, as published by the signer.
    pub async fn jwks(&self, org: &OrgName) -> Result<Value, IssueError> {
        self.signer
            .jwks(org)
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))
    }
}

impl std::fmt::Debug for TaskTokenIssuer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskTokenIssuer")
            .field("base_url", &self.base_url.as_str())
            .finish()
    }
}

#[derive(Serialize)]
struct TokenClaims<'a> {
    iss: &'a str,
    sub: String,
    aud: &'a str,
    exp: u64,
    iat: u64,
    org: &'a str,
    project: &'a str,
    agent: &'a str,
    /// The run the token's calls belong to: the bare workload id, which spans
    /// name as `gen_ai.conversation.id` (§15.4). Signed, so a gateway can take
    /// it over whatever the caller's baggage says.
    run: &'a str,
    revision: &'a str,
    operation: &'a str,
    trust: daimyo_types::crd::AgentTrust,
    trigger: &'a TriggerInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    act: Option<&'a Actor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    swarm_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    swarm_alias: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    purpose: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowance: Option<&'a AllowanceClaim>,
}

impl<'a> TokenClaims<'a> {
    fn new(issuer: &'a str, claims: &'a TaskClaims) -> Self {
        Self {
            iss: issuer,
            sub: daimyo_types::principal::workload_sub(
                &claims.org,
                &claims.project,
                &claims.agent,
                &claims.workload,
            ),
            aud: &claims.aud,
            exp: u64::try_from(claims.exp.timestamp()).unwrap_or(0),
            iat: u64::try_from(Utc::now().timestamp()).unwrap_or(0),
            org: claims.org.as_str(),
            project: claims.project.as_str(),
            agent: claims.agent.as_str(),
            run: claims.workload.as_str(),
            revision: claims.revision.as_str(),
            operation: claims.operation.as_str(),
            trust: claims.trust,
            trigger: &claims.trigger,
            act: claims.act.as_ref(),
            swarm_id: claims.swarm.as_ref().map(|s| s.id.as_str()),
            swarm_alias: claims.swarm.as_ref().map(|s| s.alias.as_str()),
            purpose: None,
            allowance: None,
        }
    }
}

/// The fence claims of one git proxy token.
struct GitProxyExtraFences {
    fence: Option<GitFenceClaim>,
    held_fences: Vec<GitFenceClaim>,
    lease_required: bool,
}

/// The payload of a git proxy token (§10.3).
#[derive(Serialize)]
struct GitProxyClaims<'a> {
    iss: &'a str,
    sub: String,
    aud: &'a str,
    purpose: &'a str,
    exp: u64,
    iat: u64,
    jti: &'a str,
    org: &'a str,
    project: &'a str,
    agent: &'a str,
    run: &'a str,
    revision: &'a str,
    trust: daimyo_types::crd::AgentTrust,
    #[serde(skip_serializing_if = "Option::is_none")]
    act: Option<&'a Actor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    swarm_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    swarm_alias: Option<&'a str>,
    #[serde(flatten)]
    extra: GitProxyExtra,
}

/// The payload of a 0-LLM workflow or machine `call` token.
#[derive(Serialize)]
struct CallJwtClaims<'a> {
    iss: &'a str,
    sub: &'a str,
    aud: &'a str,
    purpose: &'a str,
    exp: u64,
    iat: u64,
    org: &'a str,
    project: &'a str,
    caller: &'a str,
    run: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    swarm_id: Option<&'a str>,
}
