//! OIDC discovery, JWKS and the liveness and readiness probes (§7.2, §14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::OrgName;
use serde_json::{Value, json};

use crate::extract::Path;
use crate::state::ApiState;

/// `GET /orgs/{org}/.well-known/openid-configuration` — the org's issuer
/// document, as the agent SDK and the CLI expect it (§7.2).
#[utoipa::path(
    get,
    path = "/orgs/{org}/.well-known/openid-configuration",
    tag = "meta",
    params(("org" = String, Path, description = "Organization name")),
    responses(
        (status = 200, description = "The org's OIDC discovery document.", body = crate::dto::JsonDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
    ),
)]
pub async fn openid_configuration(
    State(state): State<Arc<ApiState>>,
    Path(org): Path<OrgName>,
) -> Response {
    match state.discovery(&org).await {
        Ok(document) => json_response(document),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /orgs/{org}/jwks.json` — the keys task tokens are signed with (§7.2).
#[utoipa::path(
    get,
    path = "/orgs/{org}/jwks.json",
    tag = "meta",
    params(("org" = String, Path, description = "Organization name")),
    responses(
        (status = 200, description = "The org's JSON Web Key Set.", body = crate::dto::JsonDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
        (status = 503, description = "The org's signing keys are unavailable.", body = crate::dto::ProblemDoc),
    ),
)]
pub async fn jwks(State(state): State<Arc<ApiState>>, Path(org): Path<OrgName>) -> Response {
    match state.jwks(&org).await {
        Ok(document) => json_response(document),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /healthz` — the process is alive.
#[utoipa::path(get, path = "/healthz", tag = "meta", responses((status = 200, description = "The process is alive.", body = crate::dto::JsonDoc)))]
pub async fn healthz() -> Response {
    json_response(json!({ "status": "ok" }))
}

/// How long `/readyz` waits for the database before reporting it unreachable:
/// well inside the chart's 2 s readiness timeout.
const DATABASE_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// `GET /readyz` — the database is reachable.
///
/// Readiness depends only on Postgres, checked within
/// [`DATABASE_CHECK_TIMEOUT`]: the outbox and the engine tolerate a NATS
/// outage, so NATS state is reported in the body and as `daimyo_nats_up`,
/// never as a failed probe (a NATS outage must not take every API replica
/// out of the Service). The NATS state is the background checker's last
/// probe ([`crate::NatsHealth`]); `/readyz` never waits on NATS.
#[utoipa::path(get, path = "/readyz", tag = "meta", responses((status = 200, description = "The database is reachable; `checks.nats` reports NATS.", body = crate::dto::JsonDoc), (status = 503, description = "The database is unreachable.", body = crate::dto::JsonDoc)))]
pub async fn readyz(State(state): State<Arc<ApiState>>) -> Response {
    let database = tokio::time::timeout(DATABASE_CHECK_TIMEOUT, database_check(&state))
        .await
        .unwrap_or_else(|_| Err(format!("timed out after {DATABASE_CHECK_TIMEOUT:?}")));
    let (status, body) = readiness(database, state.nats_health().status());
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        Json(body),
    )
        .into_response()
}

/// `SELECT 1` in an engine transaction.
async fn database_check(state: &ApiState) -> Result<(), String> {
    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    sqlx::query("SELECT 1")
        .execute(&mut *tx)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

/// The probe status and body for the database and NATS check results.
fn readiness(
    database: Result<(), String>,
    nats: Result<(), String>,
) -> (axum::http::StatusCode, Value) {
    let ready = database.is_ok();
    let mut checks = serde_json::Map::new();
    checks.insert(
        "database".to_owned(),
        match &database {
            Ok(()) => json!("ok"),
            Err(err) => json!(err),
        },
    );
    checks.insert(
        "nats".to_owned(),
        json!(if nats.is_ok() { "ok" } else { "unavailable" }),
    );
    if let Err(err) = &nats {
        checks.insert("natsError".to_owned(), json!(err));
    }
    let status = if ready {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    };
    let body = json!({ "status": if ready { "ready" } else { "not ready" }, "checks": Value::Object(checks) });
    (status, body)
}

/// A JSON response with no-store caching.
fn json_response(body: Value) -> Response {
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Json(body),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A NATS outage leaves the replica ready and says so in the body.
    #[test]
    fn nats_down_is_reported_but_does_not_fail_readiness() {
        let (status, body) = readiness(Ok(()), Err("connection refused".to_owned()));
        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(body["status"], json!("ready"));
        assert_eq!(body["checks"]["nats"], json!("unavailable"));

        let (status, body) = readiness(Ok(()), Ok(()));
        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(body["checks"]["nats"], json!("ok"));

        let (status, _) = readiness(Err("db down".to_owned()), Ok(()));
        assert_eq!(status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    }
}
