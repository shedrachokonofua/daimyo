//! On-demand audit chain verification (§15.2).
//!
//! `GET /v1/orgs/{org}/audit:verify` walks the org's whole hash chain from its
//! first record and reports whether it verifies or the first record that
//! breaks it. Requires `audit::verify` on the org, which no baseline policy
//! grants: an org `Policy` gives it to the org's admins.

use std::sync::Arc;

use crate::extract::Path;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::audit::{self, ChainBreak};
use daimyo_types::ids::OrgName;
use serde::{Deserialize, Serialize};

use crate::state::{ApiState, unavailable_store};

/// Path parameters of the audit routes.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct AuditPath {
    /// The organization whose audit chain is verified.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// The outcome of verifying an org's audit chain.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuditVerifyDoc {
    /// Whether the linked chain verifies.
    pub ok: bool,
    /// Linked records checked: the whole linked chain, or up to and including
    /// the first broken record.
    pub records: u64,
    /// Unlinked records currently awaiting the audit linker (not a failure).
    pub unlinked: u64,
    /// The first record that breaks the chain; absent when `ok`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub broken: Option<AuditBreakDoc>,
}

/// The first record that does not link to the one before it.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuditBreakDoc {
    /// Position in the org's chain; 0 is the org's first record.
    pub index: u64,
    /// The record's `audit.id`.
    pub id: i64,
    /// Why the record does not verify.
    pub reason: String,
}

impl From<audit::ChainReport> for AuditVerifyDoc {
    fn from(report: audit::ChainReport) -> Self {
        Self {
            ok: report.broken.is_none(),
            records: report.records,
            unlinked: report.unlinked,
            broken: report
                .broken
                .map(|ChainBreak::Broken { index, id, reason }| AuditBreakDoc {
                    index: index as u64,
                    id,
                    reason: reason.to_owned(),
                }),
        }
    }
}

/// `GET /v1/orgs/{org}/audit:verify`.
///
/// Verifies the org's whole audit hash chain. A broken chain is still a
/// `200`: the body reports the first record that does not verify.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/audit:verify",
    tag = "audit",
    params(AuditPath),
    responses(
        (status = 200, description = "Whether the chain verifies, or its first broken record.", body = AuditVerifyDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn verify_audit(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<AuditPath>,
) -> Response {
    // authenticate_in already resolved the principal's org for this request.
    // A workload token may name a different org from the path. Check that
    // target explicitly and preserve unavailable vs missing organization.
    if principal.org() != &path.org
        && let Err(problem) = state.org_spec(&path.org).await
    {
        return crate::problem_response(problem);
    }
    let authorizer = match state.engine.authz.authorizer(&path.org).await {
        Ok(authorizer) => authorizer,
        Err(problem) => return crate::problem_response(problem),
    };
    let decision = match authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal,
                action: Action::AuditVerify,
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
                .with_detail("audit::verify is not permitted for this principal"),
        );
    }
    let mut tx = match state.store().org_tx(&path.org).await {
        Ok(tx) => tx,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    let report = match audit::verify_org(&mut tx, &path.org).await {
        Ok(report) => report,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    (StatusCode::OK, Json(AuditVerifyDoc::from(report))).into_response()
}
