//! Per-org task-token issuer (§7.2, §7.3).

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId};
use daimyo_types::principal::Actor;
use daimyo_types::task::TriggerInfo;
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::error::IssueError;
use crate::signer::Signer;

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
        self.issue_with_purpose(claims, None).await
    }

    /// Signs a Deskplane release-only token, never a renewed runtime capability.
    pub async fn issue_deskplane_release(
        &self,
        mut claims: TaskClaims,
    ) -> Result<String, IssueError> {
        claims.aud = "deskplane".into();
        self.issue_with_purpose(claims, Some("deskplane-release"))
            .await
    }

    async fn issue_with_purpose(
        &self,
        claims: TaskClaims,
        purpose: Option<&str>,
    ) -> Result<String, IssueError> {
        let kid = self
            .signer
            .kid(&claims.org)
            .await
            .map_err(|err| IssueError::Signer(err.to_string()))?;
        let issuer = self.issuer_url(&claims.org);
        let mut registered = TokenClaims::new(issuer.as_str(), &claims);
        registered.purpose = purpose;
        let payload = serde_json::to_vec(&registered).map_err(|_| IssueError::Encode)?;
        let header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": kid}))
                .map_err(|_| IssueError::Encode)?,
        );
        let signing_input = format!("{header}.{}", URL_SAFE_NO_PAD.encode(payload));
        let (signed_kid, signature) = self
            .signer
            .sign_es256(&claims.org, signing_input.as_bytes())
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

    /// OIDC discovery for `org`: issuer, `jwks_uri`, and ES256 response signing.
    pub async fn discovery(&self, org: &OrgName) -> Value {
        let issuer = self.issuer_url(org);
        json!({
            "issuer": issuer.as_str(),
            "jwks_uri": format!("{}/jwks.json", issuer.as_str().trim_end_matches('/')),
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
    revision: &'a str,
    operation: &'a str,
    trust: daimyo_types::crd::AgentTrust,
    trigger: &'a TriggerInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    act: Option<&'a Actor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    purpose: Option<&'a str>,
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
            revision: claims.revision.as_str(),
            operation: claims.operation.as_str(),
            trust: claims.trust,
            trigger: &claims.trigger,
            act: claims.act.as_ref(),
            purpose: None,
        }
    }
}
