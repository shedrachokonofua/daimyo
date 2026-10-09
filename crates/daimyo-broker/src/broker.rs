//! Minting and revoking the grants a run's sidecar holds (§9.1, §9.3).

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use daimyo_identity::{RunClaims, RunTokenIssuer};
use daimyo_store::grants::{self, GrantRow};
use daimyo_types::contract::RunContext;
use daimyo_types::crd::GrantSpec;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{OperationName, RunId};
use daimyo_types::principal::Actor;
use sqlx::postgres::PgConnection;
use url::Url;

use crate::error::{BrokerError, Result};
use crate::model::{ModelKeyRequest, ModelKeys};

/// How long a credential outlives the run deadline (§7.2, §9.1).
const GRACE: Duration = Duration::minutes(5);

/// Audience of the implicit Daimyo API run token (§9.1).
const DAIMYO_AUDIENCE: &str = "daimyo";

/// `grants_issued.kind` for a LiteLLM virtual key.
const KIND_MODEL: &str = "model";

/// `grants_issued.kind` and grants-file name of the implicit Daimyo API grant.
const KIND_DAIMYO_API: &str = "daimyo_api";

/// Where the broker sends model and Daimyo API grants.
#[derive(Clone, Debug)]
pub struct BrokerConfig {
    /// LiteLLM base URL written into model grants.
    pub litellm_upstream: Url,
    /// Daimyo API base URL written into the implicit grant.
    pub api_upstream: Url,
}

impl BrokerConfig {
    /// Points model grants at `litellm_upstream` and the API grant at `api_upstream`.
    pub fn new(litellm_upstream: Url, api_upstream: Url) -> Self {
        Self {
            litellm_upstream,
            api_upstream,
        }
    }
}

/// Mints per-run grants and revokes them when the run ends (§9).
pub struct Broker {
    models: Arc<dyn ModelKeys>,
    issuer: Arc<RunTokenIssuer>,
    cfg: BrokerConfig,
}

impl Broker {
    /// Builds a broker that mints model keys through `models` and run tokens through `issuer`.
    pub fn new(models: Arc<dyn ModelKeys>, issuer: Arc<RunTokenIssuer>, cfg: BrokerConfig) -> Self {
        Self {
            models,
            issuer,
            cfg,
        }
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
            match (&spec.model, &spec.git, &spec.http) {
                (Some(model), None, None) => {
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
                (None, Some(_), None) | (None, None, Some(_)) => {}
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
