//! Prometheus `/metrics` (§15.4).
//!
//! The handler renders the engine's registry in the text exposition format.
//! It lives on the same router in tests; the server binds it to the separate
//! cluster-internal metrics port (Q7) by serving a metrics-only router there.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};

/// `GET /metrics` — every §15.4 instrument in exposition format.
#[utoipa::path(
    get,
    path = "/metrics",
    tag = "meta",
    responses((status = 200, description = "Prometheus metrics in the text exposition format.", body = String, content_type = "text/plain")),
)]
pub async fn metrics(State(state): State<Arc<crate::state::ApiState>>) -> Response {
    // Refresh the store-derived gauges from fresh counts before rendering, so
    // they reflect the store without a separate scan loop.
    refresh_store_gauges(&state).await;
    let body = state.engine.metrics.render();
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
}

/// Builds the metrics-only router the server binds to the metrics port (Q7).
///
/// Unauthenticated: the port is cluster-internal, scraped by Prometheus.
pub fn metrics_router(state: crate::state::ApiState) -> axum::Router {
    axum::Router::new()
        .route("/metrics", axum::routing::get(metrics))
        .with_state(Arc::new(state))
}

/// Recomputes `active_tasks` and `outbox_failing_rows` per org from the store.
async fn refresh_store_gauges(state: &crate::state::ApiState) {
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return,
    };
    let orgs = match daimyo_store::orgs::list(&mut tx).await {
        Ok(orgs) => orgs.into_iter().map(|row| row.org_id).collect::<Vec<_>>(),
        Err(_) => return,
    };
    let mut failing: HashMap<String, i64> = daimyo_store::outbox::count_failing_by_org(&mut tx)
        .await
        .map(|counts| counts.into_iter().collect())
        .unwrap_or_default();
    for org_id in orgs {
        let Ok(org) = org_id.parse::<daimyo_types::ids::OrgName>() else {
            continue;
        };
        let count = daimyo_store::tasks::count_active_by_org(&mut tx, &org)
            .await
            .unwrap_or(0);
        state.engine.metrics.set_active_tasks(org.as_str(), count);
        let failing_rows = failing.remove(org.as_str()).unwrap_or(0);
        state
            .engine
            .metrics
            .set_outbox_failing_rows(org.as_str(), failing_rows);
    }
    // Rows of orgs no longer listed still count, so they cannot fail unseen.
    for (org_id, count) in failing {
        state.engine.metrics.set_outbox_failing_rows(&org_id, count);
    }
    let _ = tx.commit().await;
}
