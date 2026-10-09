//! Minting and revoking the grants a run's sidecar holds (§9.1, §9.3).

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use daimyo_identity::{RunClaims, RunTokenIssuer};
use daimyo_store::grants::{self, GrantRow};
use daimyo_types::contract::RunContext;
use daimyo_types::crd::{GrantSpec, McpAuth, McpGrant};
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{OperationName, OrgName, RunId};
use daimyo_types::principal::Actor;
use sqlx::postgres::PgConnection;
use url::Url;

use crate::error::{BrokerError, Result};
use crate::model::{ModelKeyRequest, ModelKeys};
use crate::secrets::SecretStore;

/// How long a credential outlives the run deadline (§7.2, §9.1).
const GRACE: Duration = Duration::minutes(5);

/// Audience of the implicit Daimyo API run token (§9.1).
const DAIMYO_AUDIENCE: &str = "daimyo";

/// `grants_issued.kind` for a LiteLLM virtual key.
const KIND_MODEL: &str = "model";

/// `grants_issued.kind` for a git grant.
const KIND_GIT: &str = "git";

/// `grants_issued.kind` for an http grant.
const KIND_HTTP: &str = "http";

/// `grants_issued.kind` for an mcp grant.
const KIND_MCP: &str = "mcp";

/// Key of the org's GitLab bot token inside `orgs/<org>/gitlab` (Q1).
const GITLAB_TOKEN_KEY: &str = "token";

/// `grants_issued.kind` and grants-file name of the implicit Daimyo API grant.
const KIND_DAIMYO_API: &str = "daimyo_api";

/// Where the broker sends model, git and Daimyo API grants.
#[derive(Clone, Debug)]
pub struct BrokerConfig {
    /// LiteLLM base URL written into model grants.
    pub litellm_upstream: Url,
    /// Daimyo API base URL written into the implicit grant.
    pub api_upstream: Url,
    /// Git host base URL used when the org sets no `spec.git.baseUrl` (Q2).
    pub git_upstream: Url,
}

impl BrokerConfig {
    /// Points model grants at `litellm_upstream`, the API grant at
    /// `api_upstream`, and git grants at the default Git host `git_upstream`.
    pub fn new(litellm_upstream: Url, api_upstream: Url, git_upstream: Url) -> Self {
        Self {
            litellm_upstream,
            api_upstream,
            git_upstream,
        }
    }
}

/// Mints per-run grants and revokes them when the run ends (§9).
pub struct Broker {
    models: Arc<dyn ModelKeys>,
    secrets: Arc<dyn SecretStore>,
    issuer: Arc<RunTokenIssuer>,
    cfg: BrokerConfig,
}

impl Broker {
    /// Builds a broker that mints model keys through `models`, reads grant
    /// secrets through `secrets`, and signs run tokens through `issuer`.
    pub fn new(
        models: Arc<dyn ModelKeys>,
        issuer: Arc<RunTokenIssuer>,
        cfg: BrokerConfig,
        secrets: Arc<dyn SecretStore>,
    ) -> Self {
        Self {
            models,
            secrets,
            issuer,
            cfg,
        }
    }

    /// The model gateway the completion path reads spend from.
    pub fn models(&self) -> &Arc<dyn ModelKeys> {
        &self.models
    }

    /// The Git host a `git` grant points at: the org's `spec.git.baseUrl`, else
    /// the configured default (Q2).
    async fn git_upstream(&self, conn: &mut PgConnection, org: &OrgName) -> Result<Url> {
        if let Some(base) = org_git_base_url(conn, org).await? {
            return Ok(base);
        }
        Ok(self.cfg.git_upstream.clone())
    }

    /// Mints one key per `model` grant, always adds the Daimyo API grant, and
    /// records every credential in `grants_issued`.
    ///
    /// Git and http grants are not minted in M1. `act` is the delegation chain
    /// carried into the run token (§7.3).
    pub async fn mint(
        &self,
        conn: &mut PgConnection,
        run: &RunContext,
        grants: &[GrantSpec],
        operation: &OperationName,
        act: Option<Actor>,
    ) -> Result<GrantsFile> {
        let expires_at = run.deadline + GRACE;
        let mut issued = Vec::with_capacity(grants.len() + 1);

        for spec in grants {
            match (&spec.model, &spec.git, &spec.http, &spec.mcp) {
                (Some(model), None, None, None) => {
                    let (key_id, token) = self
                        .models
                        .create(ModelKeyRequest::new(
                            model.budget_usd,
                            duration_seconds(run.deadline),
                            model.models.clone(),
                            run_metadata(run),
                        ))
                        .await?;
                    grants::insert(
                        conn,
                        run.org.as_str(),
                        &grant_row(&spec.name, KIND_MODEL, Some(key_id), run, expires_at),
                    )
                    .await?;
                    issued.push(IssuedGrant::Model {
                        name: spec.name.clone(),
                        upstream: self.cfg.litellm_upstream.clone(),
                        token,
                    });
                }
                (None, Some(git_grant), None, None) => {
                    let token = self
                        .secrets
                        .read(&gitlab_secret_path(&run.org), GITLAB_TOKEN_KEY)
                        .await?;
                    grants::insert(
                        conn,
                        run.org.as_str(),
                        &grant_row(&spec.name, KIND_GIT, None, run, expires_at),
                    )
                    .await?;
                    issued.push(IssuedGrant::Git {
                        name: spec.name.clone(),
                        upstream: self.git_upstream(conn, &run.org).await?,
                        repo: git_grant.repo.clone(),
                        access: git_grant.access,
                        token,
                    });
                }
                (None, None, Some(http), None) => {
                    let token = self
                        .secrets
                        .read(&http.secret.path, &http.secret.key)
                        .await?;
                    grants::insert(
                        conn,
                        run.org.as_str(),
                        &grant_row(&spec.name, KIND_HTTP, None, run, expires_at),
                    )
                    .await?;
                    issued.push(IssuedGrant::Http {
                        name: spec.name.clone(),
                        upstream: http.base_url.clone(),
                        path_prefixes: http.path_prefixes.clone(),
                        header: http.header.name.clone(),
                        token,
                    });
                }
                (None, None, None, Some(mcp)) => {
                    let (header, token) = self
                        .mcp_credential(run, mcp, operation, act.clone())
                        .await?;
                    grants::insert(
                        conn,
                        run.org.as_str(),
                        &grant_row(&spec.name, KIND_MCP, None, run, expires_at),
                    )
                    .await?;
                    issued.push(IssuedGrant::Mcp {
                        name: spec.name.clone(),
                        upstream: mcp.url.clone(),
                        header,
                        token,
                        tools: mcp.tools.clone(),
                    });
                }
                _ => {
                    return Err(BrokerError::AmbiguousGrant {
                        name: spec.name.clone(),
                    });
                }
            }
        }

        let token = self
            .issuer
            .issue(RunClaims {
                org: run.org.clone(),
                project: run.project.clone(),
                agent: run.agent.clone(),
                run: run.id.clone(),
                revision: run.revision.clone(),
                operation: operation.clone(),
                trigger: run.trigger.clone(),
                aud: DAIMYO_AUDIENCE.to_owned(),
                exp: expires_at,
                act,
            })
            .await?;
        grants::insert(
            conn,
            run.org.as_str(),
            &grant_row(KIND_DAIMYO_API, KIND_DAIMYO_API, None, run, expires_at),
        )
        .await?;
        issued.push(IssuedGrant::DaimyoApi {
            name: KIND_DAIMYO_API.to_owned(),
            upstream: self.cfg.api_upstream.clone(),
            token: SecretString::new(token),
        });

        Ok(GrantsFile::new(run.id.clone(), issued))
    }

    /// Deletes every external key of the run and marks its grants revoked.
    ///
    /// Calling it again, or on a run that never had grants, does nothing.
    pub async fn revoke(&self, conn: &mut PgConnection, run: &RunId) -> Result<()> {
        let rows = grants::list_unrevoked_for_run(conn, run).await?;
        for row in rows {
            if row.kind == KIND_MODEL
                && let Some(key_id) = &row.external_ref
            {
                self.models.delete(key_id).await?;
            }
            grants::mark_revoked(conn, &row.id).await?;
        }
        Ok(())
    }

    /// The header name and value an `mcp` grant's sidecar route injects (§9.1).
    ///
    /// `secret` auth reads the OpenBao secret and applies the optional
    /// prefix (`Bearer`); `runToken` auth mints a run token whose `aud` is
    /// the configured audience, sent as `Authorization: Bearer <token>`.
    async fn mcp_credential(
        &self,
        run: &RunContext,
        grant: &McpGrant,
        operation: &OperationName,
        act: Option<Actor>,
    ) -> Result<(String, SecretString)> {
        match &grant.auth {
            McpAuth::Secret {
                secret,
                header,
                prefix,
            } => {
                let value = self.secrets.read(&secret.path, &secret.key).await?;
                let value = match prefix {
                    Some(prefix) => SecretString::new(format!("{prefix} {}", value.expose())),
                    None => value,
                };
                Ok((header.name.clone(), value))
            }
            McpAuth::RunToken { audience } => {
                let token = self
                    .issuer
                    .issue(RunClaims {
                        org: run.org.clone(),
                        project: run.project.clone(),
                        agent: run.agent.clone(),
                        run: run.id.clone(),
                        revision: run.revision.clone(),
                        operation: operation.clone(),
                        trigger: run.trigger.clone(),
                        aud: audience.clone(),
                        exp: run.deadline + GRACE,
                        act,
                    })
                    .await?;
                Ok((
                    "Authorization".to_owned(),
                    SecretString::new(format!("Bearer {token}")),
                ))
            }
        }
    }
}

/// LiteLLM `duration`: whole seconds from now until the deadline plus five minutes.
fn duration_seconds(deadline: DateTime<Utc>) -> String {
    let seconds = (deadline + GRACE - Utc::now()).num_seconds().max(0);
    format!("{seconds}s")
}

/// Metadata LiteLLM stores on the key (§9.1).
fn run_metadata(run: &RunContext) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("org".to_owned(), run.org.to_string()),
        ("project".to_owned(), run.project.to_string()),
        ("agent".to_owned(), run.agent.to_string()),
        ("run".to_owned(), run.id.to_string()),
    ])
}

/// The org's `spec.git.baseUrl` from the mirrored org row, if it sets one.
///
/// Falls back to `None` when the org row or the field is missing; callers use
/// the configured default then (Q2).
async fn org_git_base_url(conn: &mut PgConnection, org: &OrgName) -> Result<Option<Url>> {
    let Some(row) = daimyo_store::orgs::get(conn, org.as_str()).await? else {
        return Ok(None);
    };
    let base = row
        .spec
        .get("git")
        .and_then(|git| git.get("baseUrl"))
        .and_then(serde_json::Value::as_str)
        .map(Url::parse)
        .transpose()
        .map_err(|err| BrokerError::Model(format!("org git baseUrl does not parse: {err}")))?;
    Ok(base)
}

/// OpenBao path of the org's GitLab bot token (Q1).
fn gitlab_secret_path(org: &OrgName) -> String {
    format!("orgs/{org}/gitlab")
}

/// A `grants_issued` row for one minted credential.
fn grant_row(
    name: &str,
    kind: &str,
    external_ref: Option<String>,
    run: &RunContext,
    expires_at: DateTime<Utc>,
) -> GrantRow {
    GrantRow {
        id: format!("{run_id}:{name}", run_id = run.id),
        run_id: run.id.to_string(),
        name: name.to_owned(),
        kind: kind.to_owned(),
        external_ref,
        expires_at,
        revoked_at: None,
    }
}
