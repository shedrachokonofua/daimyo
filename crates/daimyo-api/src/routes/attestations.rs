//! Conformance attestation routes: record and list (M5, F3).
//!
//! `POST /v1/orgs/{org}/attestations` records that the conformance kit
//! checked an agent image; `GET /v1/orgs/{org}/attestations?image=` lists
//! them newest-first. Posting requires `attestation::write` on the org, which
//! the baseline policies grant to org users and services (CI).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::attestations::{self, AttestationResult};
use daimyo_types::ids::OrgName;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};

use crate::extract::{Json, Path, Query};
use crate::state::{ApiState, not_found, unavailable, unavailable_store};

/// Path parameters of the attestation routes.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct AttestationPath {
    /// The organization the attestation belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// Query parameters of the attestation listing.
#[derive(Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct AttestationQuery {
    /// Only attestations for this image digest, when present.
    #[param(value_type = Option<String>)]
    #[serde(default)]
    pub image: Option<String>,
}

/// The body `POST /v1/orgs/{org}/attestations` takes.
#[derive(Clone, Debug, PartialEq, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateAttestationRequest {
    /// The image digest the kit ran (the `@sha256:…` suffix of the image).
    pub image_digest: String,
    /// The contract the kit checked, e.g. `v1`.
    pub contract: String,
    /// Whether every check passed.
    pub result: AttestationVerdict,
    /// The kit version that ran.
    pub kit_version: String,
    /// The full conformance report.
    pub report: serde_json::Value,
}

/// `pass` or `fail`: the outcome the kit reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum AttestationVerdict {
    /// Every check passed.
    Pass,
    /// At least one check failed.
    Fail,
}

impl AttestationVerdict {
    /// The stored row form.
    fn result(self) -> AttestationResult {
        match self {
            Self::Pass => AttestationResult::Pass,
            Self::Fail => AttestationResult::Fail,
        }
    }
}

/// One attestation, as the routes return it.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AttestationDoc {
    /// Row id, a 26-character ULID.
    pub id: String,
    /// The image digest the kit ran.
    pub image_digest: String,
    /// The contract the kit checked.
    pub contract: String,
    /// Whether every check passed.
    pub result: String,
    /// The kit version that ran.
    pub kit_version: String,
    /// The `sub` of the principal that posted the report.
    pub principal: String,
    /// The full conformance report.
    pub report: serde_json::Value,
    /// When the row was recorded.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// `POST /v1/orgs/{org}/attestations`.
///
/// Records one attestation for the org; the CI/service principal posts the
/// report the kit produced. Requires `attestation::write` on the org.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/attestations",
    tag = "attestations",
    params(AttestationPath),
    request_body = CreateAttestationRequest,
    responses(
        (status = 200, description = "The recorded attestation.", body = AttestationDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_attestation(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<AttestationPath>,
    headers: axum::http::HeaderMap,
    Json(body): Json<CreateAttestationRequest>,
) -> Response {
    if state.org_spec(&path.org).await.is_err() {
        return crate::problem_response(not_found("organization", &path.org));
    }
    let authorizer = match state.engine.authz.authorizer(&path.org).await {
        Ok(authorizer) => authorizer,
        Err(problem) => return crate::problem_response(problem),
    };
    let decision = match authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::AttestationWrite,
                resource: Resource::Org {
                    org: path.org.clone(),
                },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
    {
        Ok(decision) => decision,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    if !decision.allowed {
        return crate::problem_response(
            daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied)
                .with_detail("attestation::write is not permitted for this principal"),
        );
    }
    if let Err(problem) = validate_attestation(&body) {
        return crate::problem_response(problem);
    }
    let mut tx = match state.store().org_tx(&path.org).await {
        Ok(tx) => tx,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    let id = match attestations::insert(
        &mut tx,
        path.org.as_str(),
        &body.image_digest,
        &body.contract,
        body.result.result(),
        &body.kit_version,
        &principal.sub(),
        &body.report,
    )
    .await
    {
        Ok(id) => id,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    // The decision row `authorize` wrote predates the id; this row names
    // what was recorded, in the attestation's own transaction (§15.2).
    let request_id = crate::request_id(&headers);
    if let Err(err) = daimyo_store::audit::append_in(
        &mut tx,
        &daimyo_store::audit::AuditRecord {
            org: path.org.clone(),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(&principal),
            action: Action::AttestationWrite.cedar_id().to_owned(),
            resource: format!("attestations/{id}"),
            decision: daimyo_store::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: Some(request_id),
            detail: serde_json::json!({
                "id": id,
                "imageDigest": body.image_digest,
                "contract": body.contract,
                "result": body.result.result().as_str(),
            }),
        },
    )
    .await
    {
        return crate::problem_response(unavailable_store(err));
    }
    if let Err(err) = tx.commit().await {
        return crate::problem_response(unavailable(format!("database error: {err}")));
    }
    // The attestation arrived: re-evaluate the gate for the org's agents so
    // gated revisions become `Ready` without waiting for the controller's
    // periodic recheck. A recheck failure is logged, never surfaced: the
    // attestation itself is recorded.
    recheck_for_attestation(&state, &path.org).await;
    (
        StatusCode::OK,
        Json(AttestationDoc {
            id,
            image_digest: body.image_digest,
            contract: body.contract,
            result: body.result.result().as_str().to_owned(),
            kit_version: body.kit_version,
            principal: principal.sub(),
            report: body.report,
            created_at: chrono::Utc::now(),
        }),
    )
        .into_response()
}

/// `GET /v1/orgs/{org}/attestations?image=`.
///
/// Lists the org's attestations newest-first, optionally filtered by image
/// digest. Any authenticated principal of the org may read.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/attestations",
    tag = "attestations",
    params(AttestationPath, AttestationQuery),
    responses(
        (status = 200, description = "The org's attestations.", body = crate::dto::Page<AttestationDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_attestations(
    State(state): State<Arc<ApiState>>,
    Path(path): Path<AttestationPath>,
    Query(query): Query<AttestationQuery>,
) -> Response {
    if state.org_spec(&path.org).await.is_err() {
        return crate::problem_response(not_found("organization", &path.org));
    }
    let mut tx = match state.store().org_tx(&path.org).await {
        Ok(tx) => tx,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    let rows = match attestations::list(&mut tx, path.org.as_str(), query.image.as_deref()).await {
        Ok(rows) => rows,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    Json(crate::dto::Page::last(
        rows.into_iter()
            .map(|row| AttestationDoc {
                id: row.id,
                image_digest: row.image_digest,
                contract: row.contract,
                result: row.result.as_str().to_owned(),
                kit_version: row.kit_version,
                principal: row.principal,
                report: row.report,
                created_at: row.created_at,
            })
            .collect(),
    ))
    .into_response()
}

/// Re-evaluates the attestation gate for every agent of `org`.
///
/// Called when an attestation arrives so gated revisions become `Ready`
/// without waiting for the controller's periodic recheck. Failures are
/// logged, never surfaced: the attestation itself is already recorded.
async fn recheck_for_attestation(state: &ApiState, org: &OrgName) {
    let agents = {
        let mut tx = match state.store().engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                tracing::warn!(error = %err, "attestation recheck could not start");
                return;
            }
        };
        match daimyo_store::agents::list(&mut tx, org.as_str()).await {
            Ok(agents) => agents
                .into_iter()
                .filter_map(|row| daimyo_types::ids::AgentName::new(&row.name).ok())
                .collect::<Vec<_>>(),
            Err(err) => {
                tracing::warn!(error = %err, "attestation recheck could not list agents");
                return;
            }
        }
    };
    for agent in agents {
        if let Err(err) = daimyo_config::recheck_attestations(
            state.store(),
            org,
            &agent,
            state.require_attestations(),
        )
        .await
        {
            tracing::warn!(error = %err, agent = %agent, "attestation recheck failed");
        }
    }
}

/// Contract versions the conformance kit can attest (`daimyo-conformance`'s
/// `CONTRACT_VERSION`).
const KNOWN_CONTRACTS: &[&str] = &["v1"];

/// Rejects an attestation whose digest is not `sha256:<64 lowercase hex>` or
/// whose contract is not a known version.
fn validate_attestation(body: &CreateAttestationRequest) -> Result<(), Problem> {
    let digest_ok = body
        .image_digest
        .strip_prefix("sha256:")
        .is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        });
    if !digest_ok {
        return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "imageDigest {:?} is not sha256:<64 lowercase hex digits>",
            body.image_digest
        )));
    }
    if !KNOWN_CONTRACTS.contains(&body.contract.as_str()) {
        return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "contract {:?} is not a known contract version (known: {})",
            body.contract,
            KNOWN_CONTRACTS.join(", ")
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(digest: &str, contract: &str) -> CreateAttestationRequest {
        CreateAttestationRequest {
            image_digest: digest.to_owned(),
            contract: contract.to_owned(),
            result: AttestationVerdict::Pass,
            kit_version: "1".to_owned(),
            report: serde_json::Value::Null,
        }
    }

    #[test]
    fn attestations_need_a_sha256_digest_and_a_known_contract() {
        let good = format!("sha256:{}", "a1".repeat(32));
        assert!(validate_attestation(&body(&good, "v1")).is_ok());
        for digest in [
            "",
            "not-a-digest",
            "sha256:abc",
            &format!("sha512:{}", "a1".repeat(32)),
            &format!("sha256:{}", "G1".repeat(32)),
        ] {
            let problem = validate_attestation(&body(digest, "v1")).unwrap_err();
            assert_eq!(problem.status(), 422, "{digest}");
        }
        for contract in ["", "v999", "anything"] {
            let problem = validate_attestation(&body(&good, contract)).unwrap_err();
            assert_eq!(problem.status(), 422, "{contract}");
        }
    }
}
