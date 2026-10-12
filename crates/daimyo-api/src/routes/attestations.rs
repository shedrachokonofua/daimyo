//! Conformance attestation routes: record, read, list and revoke (M5, F3;
//! revocation and source, campaign 2 I-D3).
//!
//! `POST /v1/orgs/{org}/attestations` records that the conformance kit checked
//! an agent image; `GET /v1/orgs/{org}/attestations?image=` lists them
//! newest-first, and `GET …/attestations/{id}` reads one. `POST
//! …/attestations/{id}:revoke` revokes one, after which the org's agents
//! re-evaluate their gate. Posting and revoking require `attestation::write` on
//! the org, which the baseline policies grant to org users and services (CI).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::attestations::{self, AttestationResult, AttestationRow, AttestationSource};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::extract::{Json, Path, Query};
use crate::state::{ApiState, not_found, unavailable, unavailable_store};

/// Path parameters of the attestation routes.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct AttestationPath {
    /// The organization the attestation belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// Path parameters of one attestation: `{id}` may carry the `:revoke` suffix.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct AttestationItemPath {
    /// The organization the attestation belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
    /// The attestation id, with `:revoke` on the revoke route.
    pub id: String,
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
    /// Opaque cursor from the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page size (1-100, default 100).
    #[serde(default = "default_limit")]
    pub limit: i64,
}

/// The default page size.
fn default_limit() -> i64 {
    100
}

/// The separator between an attestation's keyset parts; neither an RFC 3339
/// time nor an attestation id can hold it.
const KEY_SEPARATOR: char = '\u{1f}';

/// The cursor position of an attestation: its `(created_at, id)` keyset.
fn encode_position(row: &AttestationRow) -> String {
    format!(
        "{}{KEY_SEPARATOR}{}",
        row.created_at
            .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        row.id
    )
}

/// The keyset a cursor position names, or `invalid-input`.
fn decode_position(position: &str) -> Result<(chrono::DateTime<chrono::Utc>, String), Problem> {
    let invalid = || {
        Problem::new(ProblemKind::InvalidInput)
            .with_detail("cursor is not one a previous page returned")
    };
    let (at, id) = position.split_once(KEY_SEPARATOR).ok_or_else(invalid)?;
    let at = chrono::DateTime::parse_from_rfc3339(at).map_err(|_| invalid())?;
    Ok((at.with_timezone(&chrono::Utc), id.to_owned()))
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
    /// The full conformance report. A full kit report makes the attestation
    /// `source: kit`; anything else is recorded as `manual`.
    pub report: serde_json::Value,
}

/// The body `POST /v1/orgs/{org}/attestations/{id}:revoke` takes.
#[derive(Clone, Debug, PartialEq, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RevokeAttestationRequest {
    /// Why the attestation is revoked; recorded on the attestation and in the
    /// audit trail.
    pub reason: String,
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
    /// Where the report came from: `kit` when it is a full kit report, else
    /// `manual`.
    pub source: String,
    /// The full conformance report.
    pub report: serde_json::Value,
    /// When the row was recorded.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When the attestation was revoked, once it is. A revoked attestation
    /// never opens the gate.
    #[schema(value_type = Option<String>, format = DateTime)]
    pub revoked_at: Option<chrono::DateTime<chrono::Utc>>,
    /// The `sub` of the principal that revoked it.
    pub revoked_by: Option<String>,
    /// The reason it was revoked.
    pub revocation_reason: Option<String>,
}

impl AttestationDoc {
    /// The wire form of a stored row.
    fn from_row(row: AttestationRow) -> Self {
        let (revoked_at, revoked_by, revocation_reason) = match row.revocation {
            Some(revocation) => (
                Some(revocation.at),
                Some(revocation.by),
                Some(revocation.reason),
            ),
            None => (None, None, None),
        };
        Self {
            id: row.id,
            image_digest: row.image_digest,
            contract: row.contract,
            result: row.result.as_str().to_owned(),
            kit_version: row.kit_version,
            principal: row.principal,
            source: row.source.as_str().to_owned(),
            report: row.report,
            created_at: row.created_at,
            revoked_at,
            revoked_by,
            revocation_reason,
        }
    }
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
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<AttestationPath>,
    headers: HeaderMap,
    Json(body): Json<CreateAttestationRequest>,
) -> Response {
    if state.org_spec(&path.org).await.is_err() {
        return crate::problem_response(not_found("organization", &path.org));
    }
    if let Err(problem) = authorize_write(&state, &principal, &path.org).await {
        return crate::problem_response(problem);
    }
    if let Err(problem) = validate_attestation(&body) {
        return crate::problem_response(problem);
    }
    let source = if is_kit_report(&body.report) {
        AttestationSource::Kit
    } else {
        AttestationSource::Manual
    };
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
        source,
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
            resource: format!("orgs/{}/attestations/{id}", path.org),
            decision: daimyo_store::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: Some(request_id),
            detail: serde_json::json!({
                "id": id,
                "imageDigest": body.image_digest,
                "contract": body.contract,
                "result": body.result.result().as_str(),
                "source": source.as_str(),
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
        axum::Json(AttestationDoc {
            id,
            image_digest: body.image_digest,
            contract: body.contract,
            result: body.result.result().as_str().to_owned(),
            kit_version: body.kit_version,
            principal: principal.sub(),
            source: source.as_str().to_owned(),
            report: body.report,
            created_at: chrono::Utc::now(),
            revoked_at: None,
            revoked_by: None,
            revocation_reason: None,
        }),
    )
        .into_response()
}

/// `GET /v1/orgs/{org}/attestations?image=&cursor=&limit=`.
///
/// One page of the org's attestations newest-first, optionally filtered by
/// image digest; `nextCursor` pages on. Any authenticated principal of the
/// org may read.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/attestations",
    tag = "attestations",
    params(AttestationPath, AttestationQuery),
    responses(
        (status = 200, description = "One page of the org's attestations.", body = crate::dto::Page<AttestationDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The cursor is not one a page returned.", body = crate::dto::ProblemDoc),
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
    let after = match crate::dto::decode_cursor(query.cursor)
        .and_then(|position| position.as_deref().map(decode_position).transpose())
    {
        Ok(after) => after,
        Err(problem) => return crate::problem_response(problem),
    };
    let limit = query.limit.clamp(1, 100);
    let mut tx = match state.store().org_tx(&path.org).await {
        Ok(tx) => tx,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    // One row past the page says whether another page follows.
    let mut rows = match attestations::list_page(
        &mut tx,
        path.org.as_str(),
        query.image.as_deref(),
        after.as_ref().map(|(at, id)| (*at, id.as_str())),
        limit + 1,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    let next = if rows.len() as i64 > limit {
        rows.truncate(limit as usize);
        rows.last().map(encode_position)
    } else {
        None
    };
    axum::Json(crate::dto::Page {
        items: rows.into_iter().map(AttestationDoc::from_row).collect(),
        next_cursor: crate::dto::encode_cursor(next),
    })
    .into_response()
}

/// `GET /v1/orgs/{org}/attestations/{id}`.
///
/// Reads one attestation of the org, revoked or not. Any authenticated
/// principal of the org may read.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/attestations/{id}",
    tag = "attestations",
    params(AttestationItemPath),
    responses(
        (status = 200, description = "The attestation.", body = AttestationDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such attestation.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_attestation(
    State(state): State<Arc<ApiState>>,
    Path(path): Path<AttestationItemPath>,
) -> Response {
    if state.org_spec(&path.org).await.is_err() {
        return crate::problem_response(not_found("organization", &path.org));
    }
    let mut tx = match state.store().org_tx(&path.org).await {
        Ok(tx) => tx,
        Err(err) => return crate::problem_response(unavailable_store(err)),
    };
    match attestations::get(&mut tx, path.org.as_str(), &path.id).await {
        Ok(Some(row)) => axum::Json(AttestationDoc::from_row(row)).into_response(),
        Ok(None) => crate::problem_response(not_found("attestation", &path.id)),
        Err(err) => crate::problem_response(unavailable_store(err)),
    }
}

/// `POST /v1/orgs/{org}/attestations/{id}:revoke`.
///
/// Revokes the attestation: it no longer opens the gate, and the org's agents
/// whose revisions relied on it turn `Ready=False` with reason
/// `AttestationRevoked`, unless another passing attestation stands. Requires
/// `attestation::write` on the org.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/attestations/{id}:revoke",
    tag = "attestations",
    params(AttestationItemPath),
    request_body = RevokeAttestationRequest,
    responses(
        (status = 200, description = "The revoked attestation.", body = AttestationDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such attestation.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The attestation is already revoked.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The reason is empty.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn revoke_attestation(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<AttestationItemPath>,
    headers: HeaderMap,
    Json(body): Json<RevokeAttestationRequest>,
) -> Response {
    let Some(id) = revoke_target(&path.id) else {
        return crate::problem_response(not_found("attestation", &path.id));
    };
    let request_id = crate::request_id(&headers);
    match revoke(
        &state,
        &principal,
        &path.org,
        &id,
        &body.reason,
        Some(request_id.as_str()),
    )
    .await
    {
        Ok(doc) => axum::Json(doc).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Revokes attestation `id` of `org` as `principal` (I-D3), for the REST route
/// and the MCP tool alike.
///
/// Requires `attestation::write` on the org and a non-empty reason. The row
/// and its audit record commit together; then the org's agents re-evaluate
/// their gate. Revoking an attestation twice is a conflict.
pub(crate) async fn revoke(
    state: &ApiState,
    principal: &Principal,
    org: &OrgName,
    id: &str,
    reason: &str,
    request_id: Option<&str>,
) -> Result<AttestationDoc, Problem> {
    if state.org_spec(org).await.is_err() {
        return Err(not_found("organization", org));
    }
    authorize_write(state, principal, org).await?;
    let reason = reason.trim();
    if reason.is_empty() {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("a revocation needs a reason")
            .with_extra(
                "errors",
                serde_json::json!([{ "field": "reason", "message": "is required" }]),
            ));
    }
    let mut tx = state.store().org_tx(org).await.map_err(unavailable_store)?;
    let row = match attestations::revoke(&mut tx, org.as_str(), id, &principal.sub(), reason)
        .await
        .map_err(unavailable_store)?
    {
        attestations::RevokeOutcome::Revoked(row) => row,
        attestations::RevokeOutcome::AlreadyRevoked(_) => {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("attestation {id} is already revoked")));
        }
        attestations::RevokeOutcome::NotFound => return Err(not_found("attestation", id)),
    };
    daimyo_store::audit::append_in(
        &mut tx,
        &daimyo_store::audit::AuditRecord {
            org: org.clone(),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            action: Action::AttestationWrite.cedar_id().to_owned(),
            resource: format!("orgs/{org}/attestations/{id}"),
            decision: daimyo_store::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail: serde_json::json!({
                "id": id,
                "revoked": true,
                "reason": reason,
                "imageDigest": row.image_digest,
                "contract": row.contract,
            }),
        },
    )
    .await
    .map_err(unavailable_store)?;
    tx.commit()
        .await
        .map_err(|err| unavailable(format!("database error: {err}")))?;
    recheck_for_attestation(state, org).await;
    Ok(AttestationDoc::from_row(row))
}

/// The attestation a `{id}:revoke` segment addresses, or `None` when the
/// segment does not end in `:revoke`.
fn revoke_target(segment: &str) -> Option<String> {
    let id = segment.strip_suffix(":revoke")?;
    (!id.is_empty()).then(|| id.to_owned())
}

/// Requires `attestation::write` on `org` for `principal`, recording the
/// decision.
async fn authorize_write(
    state: &ApiState,
    principal: &Principal,
    org: &OrgName,
) -> Result<(), Problem> {
    let authorizer = state.engine.authz.authorizer(org).await?;
    let decision = authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::AttestationWrite,
                resource: Resource::Org { org: org.clone() },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(unavailable_store)?;
    if !decision.allowed {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("attestation::write is not permitted for this principal"));
    }
    Ok(())
}

/// Re-evaluates the attestation gate for every agent of `org`.
///
/// Called when an attestation arrives or is revoked so gated revisions move
/// without waiting for the controller's periodic recheck. Failures are
/// logged, never surfaced: the attestation change itself is already recorded.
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

/// Whether `report` is a full conformance report as the kit writes it: a
/// `checks` array with the report's `kit_version` and `contract`. Only such a
/// report makes an attestation `source: kit`.
fn is_kit_report(report: &Value) -> bool {
    report.get("checks").is_some_and(Value::is_array)
        && report.get("kit_version").is_some_and(Value::is_string)
        && report.get("contract").is_some_and(Value::is_string)
}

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

    #[test]
    fn only_a_full_kit_report_is_kit_sourced() {
        let kit = serde_json::json!({
            "checks": [{"name": "readiness", "status": "pass", "detail": ""}],
            "kit_version": "0.1.0",
            "contract": "v1",
        });
        assert!(is_kit_report(&kit));
        for report in [
            Value::Null,
            serde_json::json!({"checks": []}),
            serde_json::json!({"checks": [], "kit_version": "0.1.0"}),
            serde_json::json!({"checks": "none", "kit_version": "0.1.0", "contract": "v1"}),
            serde_json::json!({"kitVersion": "0.1.0", "checks": [], "contract": "v1"}),
        ] {
            assert!(!is_kit_report(&report), "{report}");
        }
    }

    #[test]
    fn revoke_addresses_an_id_with_the_revoke_suffix() {
        assert_eq!(revoke_target("01ABC:revoke").as_deref(), Some("01ABC"));
        assert_eq!(revoke_target("01ABC"), None);
        assert_eq!(revoke_target(":revoke"), None);
        assert_eq!(revoke_target("01ABC:cancel"), None);
    }
}
