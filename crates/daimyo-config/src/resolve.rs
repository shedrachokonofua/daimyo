//! Endpoint resolution, including canary weights (§6.2, §15.3).

use rand::{Rng, RngExt};
use sqlx::PgConnection;

use daimyo_store::agents;
use daimyo_store::endpoints;
use daimyo_store::revisions;
use daimyo_types::ids::RevisionId;

/// Why an endpoint could not be resolved to a revision.
#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    /// The store rejected the query.
    #[error(transparent)]
    Store(#[from] daimyo_store::StoreError),
    /// No agent of that name is mirrored (never applied, or deleted).
    #[error("agent {agent} not found")]
    AgentNotFound {
        /// Agent name.
        agent: String,
    },
    /// The agent is mirrored but has no endpoint of that name.
    #[error("endpoint {endpoint} of {agent} not found")]
    NotFound {
        /// Agent name.
        agent: String,
        /// Endpoint name.
        endpoint: String,
    },
    /// The endpoint names a revision that is missing, not ready, or retired
    /// (its agent was deleted, §6.5).
    #[error("endpoint {endpoint} of {agent} has no ready revision")]
    NotReady {
        /// Agent name.
        agent: String,
        /// Endpoint name.
        endpoint: String,
    },
}

/// Resolves `endpoint` to the revision a new task should pin (§15.3).
///
/// `revision: latest` was already resolved to a concrete id when the endpoint
/// was upserted, so this reads that row. When the row carries a canary,
/// `rng` draws `0..100` and the canary wins when the draw is strictly below
/// `canary_weight`: weight 0 never selects it, weight 100 always does. A
/// canary that is not ready falls back to the stable revision. A retired
/// revision (one a deleted agent of the same name compiled) never resolves.
/// An agent with no mirrored row is [`ResolveError::AgentNotFound`].
pub async fn resolve_endpoint(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    endpoint: &str,
    rng: &mut impl Rng,
) -> Result<RevisionId, ResolveError> {
    let Some(row) = endpoints::get(conn, org, agent, endpoint).await? else {
        if agents::get(conn, org, agent).await?.is_none() {
            return Err(ResolveError::AgentNotFound {
                agent: agent.to_owned(),
            });
        }
        return Err(ResolveError::NotFound {
            agent: agent.to_owned(),
            endpoint: endpoint.to_owned(),
        });
    };

    let use_canary = match (row.canary_revision.as_deref(), row.canary_weight) {
        (Some(canary), Some(weight)) if weight > 0 => {
            let picked = weight >= 100 || rng.random_range(0..100) < weight;
            picked
                && revisions::get(conn, org, agent, canary)
                    .await?
                    .is_some_and(|revision| runnable(&revision))
        }
        _ => false,
    };

    let id = if use_canary {
        row.canary_revision.expect("canary checked above")
    } else {
        row.revision
    };

    let revision = revisions::get(conn, org, agent, &id).await?;
    match revision {
        Some(revision) if runnable(&revision) => Ok(parse_revision(&revision.id)?),
        _ => Err(ResolveError::NotReady {
            agent: agent.to_owned(),
            endpoint: endpoint.to_owned(),
        }),
    }
}

/// Whether new work may pin `revision`: ready, and not retired by a delete
/// of its agent (§6.5).
fn runnable(revision: &revisions::RevisionRow) -> bool {
    revision.ready && revision.retired_at.is_none()
}

fn parse_revision(id: &str) -> Result<RevisionId, ResolveError> {
    id.parse::<RevisionId>().map_err(|source| {
        daimyo_store::StoreError::invalid_id("revision", id.to_owned(), source).into()
    })
}

/// The stable and canary pair an endpoint spec resolves to, if it can.
pub(crate) struct ResolvedEndpoint {
    /// Revision the endpoint pins.
    pub revision: String,
}

/// Resolves one endpoint spec against the revisions already stored.
///
/// `stable` is the endpoint named `stable` or, when absent, the only endpoint
/// without a weight. A weighted endpoint is the canary of `stable` (§15.3);
/// its own row still records the revision it pins so it can be addressed by
/// name. Returns `None` when `revision: latest` and the agent's current
/// revision is not ready (yet): the caller keeps the endpoint's previous row.
pub(crate) async fn resolve_spec(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    spec: &daimyo_types::crd::EndpointSpec,
) -> Result<Option<ResolvedEndpoint>, daimyo_store::StoreError> {
    let Some(pinned) = pinned_revision(conn, org, agent, &spec.revision).await? else {
        return Ok(None);
    };
    Ok(Some(ResolvedEndpoint { revision: pinned }))
}

async fn pinned_revision(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    revision: &daimyo_types::crd::RevisionRef,
) -> Result<Option<String>, daimyo_store::StoreError> {
    match revision {
        daimyo_types::crd::RevisionRef::Pinned(id) => Ok(Some(id.to_string())),
        daimyo_types::crd::RevisionRef::Latest => current_ready(conn, org, agent).await,
    }
}

/// The revision compiled from the agent's current spec, when it is ready.
///
/// Not the highest `r-<n>`: a spec reverted to earlier content dedups to the
/// earlier revision (§6.2), and `latest` must run what the spec says.
async fn current_ready(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
) -> Result<Option<String>, daimyo_store::StoreError> {
    let Some(current) = daimyo_store::agents::get(conn, org, agent)
        .await?
        .and_then(|row| row.current_revision)
    else {
        return Ok(None);
    };
    Ok(revisions::get(conn, org, agent, &current)
        .await?
        .filter(runnable)
        .map(|row| row.id))
}

/// Attaches the canary of `stable` onto the stable endpoint row (§15.3).
///
/// The canary is the endpoint literally named `canary` when present, otherwise
/// any other endpoint carrying a weight. A canary whose revision is not ready
/// is recorded but never selected by [`resolve_endpoint`].
pub(crate) async fn canary_of(
    endpoints: &std::collections::BTreeMap<String, daimyo_types::crd::EndpointSpec>,
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    stable: &str,
) -> Result<Option<(String, i32)>, daimyo_store::StoreError> {
    let Some((_name, spec)) = endpoints
        .iter()
        .find(|(name, _)| name.as_str() == "canary")
        .or_else(|| {
            endpoints
                .iter()
                .find(|(name, spec)| name.as_str() != stable && spec.weight.is_some())
        })
    else {
        return Ok(None);
    };
    let Some(revision) = pinned_revision(conn, org, agent, &spec.revision).await? else {
        return Ok(None);
    };
    let weight = i32::from(spec.weight.unwrap_or(0).min(100));
    Ok(Some((revision, weight)))
}
