//! OIDC discovery, JWKS and the liveness and readiness probes (§7.2, §14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::OrgName;
use serde_json::{Value, json};

use crate::state::ApiState;

/// `GET /orgs/{org}/.well-known/openid-configuration` — the org's issuer
/// document, as the agent SDK and the CLI expect it (§7.2).
#[utoipa::path(
    get,
    path = "/orgs/{org}/.well-known/openid-configuration",
    tag = "meta",
    params(("org" = String, Path, description = "Organization name")),
    responses((status = 200, description = "The org's OIDC discovery document.", body = crate::dto::JsonDoc)),
)]
pub async fn openid_configuration(
    State(state): State<Arc<ApiState>>,
    Path(org): Path<OrgName>,
) -> Response {
    json_response(state.discovery(&org).await)
}

/// `GET /orgs/{org}/jwks.json` — the keys task tokens are signed with (§7.2).
#[utoipa::path(
    get,
    path = "/orgs/{org}/jwks.json",
    tag = "meta",
    params(("org" = String, Path, description = "Organization name")),
    responses((status = 200, description = "The org's JSON Web Key Set.", body = crate::dto::JsonDoc)),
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

/// `GET /readyz` — the database and NATS are reachable.
#[utoipa::path(get, path = "/readyz", tag = "meta", responses((status = 200, description = "The dependencies are reachable.", body = crate::dto::JsonDoc), (status = 503, description = "A dependency is unreachable.", body = crate::dto::JsonDoc)))]
pub async fn readyz(State(state): State<Arc<ApiState>>) -> Response {
    let mut checks = serde_json::Map::new();
    let mut ready = true;

    match state.store().engine_tx().await {
        Ok(mut tx) => match sqlx::query("SELECT 1").execute(&mut *tx).await {
            Ok(_) => checks.insert("database".to_owned(), json!("ok")),
            Err(err) => {
                ready = false;
                checks.insert("database".to_owned(), json!(err.to_string()))
            }
        },
        Err(err) => {
            ready = false;
            checks.insert("database".to_owned(), json!(err.to_string()))
        }
    };

    match state.nats.default_context().query_account().await {
        Ok(_) => checks.insert("nats".to_owned(), json!("ok")),
        Err(err) => {
            ready = false;
            checks.insert("nats".to_owned(), json!(err.to_string()))
        }
    };

    let status = if ready {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    };
    let body = json!({ "status": if ready { "ready" } else { "not ready" }, "checks": Value::Object(checks) });
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        Json(body),
    )
        .into_response()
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
