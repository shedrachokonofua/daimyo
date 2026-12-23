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

/// Recomputes the gauges per org: `active_tasks`, `active_sandboxes`,
/// `active_sessions`, `approvals_open`, `outbox_failing_rows` and
/// `trigger_events_failing` from the
/// store, so every replica reports the org's true count, then
/// `trigger_consumer_pending` from JetStream once the transaction is done.
async fn refresh_store_gauges(state: &crate::state::ApiState) {
    let metrics = &state.engine.metrics;
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return,
    };
    let orgs = match daimyo_store::orgs::list(&mut tx).await {
        Ok(orgs) => orgs
            .into_iter()
            .filter_map(|row| row.org_id.parse::<daimyo_types::ids::OrgName>().ok())
            .collect::<Vec<_>>(),
        Err(_) => return,
    };
    let mut failing: HashMap<String, i64> = daimyo_store::outbox::count_failing_by_org(&mut tx)
        .await
        .map(|counts| counts.into_iter().collect())
        .unwrap_or_default();
    let mut events: HashMap<String, i64> = daimyo_store::trigger_failures::count_by_org(&mut tx)
        .await
        .map(|counts| counts.into_iter().collect())
        .unwrap_or_default();
    for org in &orgs {
        let tasks = daimyo_store::tasks::count_active_by_org(&mut tx, org)
            .await
            .unwrap_or(0);
        metrics.set_active_tasks(org.as_str(), tasks);
        for group in daimyo_store::lease_groups::view(&mut tx, org.as_str(), None)
            .await
            .unwrap_or_default()
        {
            let capacity = group.spec.rules().capacity;
            for (state, count) in [
                ("capacity", capacity),
                ("used", group.in_use),
                ("waiting", group.count("waiting")),
                ("resting", group.count("resting")),
            ] {
                metrics.set_lease_places(org.as_str(), &group.name, state, count);
            }
        }
        let sandboxes = daimyo_store::sandboxes::count_active_by_org(&mut tx, org)
            .await
            .unwrap_or(0);
        metrics.set_active_sandboxes(org.as_str(), sandboxes);
        let sessions = daimyo_store::sessions::count_hot_by_org(&mut tx, org)
            .await
            .unwrap_or(0);
        metrics.set_active_sessions(org.as_str(), sessions);
        let approvals = daimyo_store::approvals::count_open_by_org(&mut tx, org.as_str())
            .await
            .unwrap_or(0);
        metrics.set_approvals_open(org.as_str(), approvals);
        let failing_rows = failing.remove(org.as_str()).unwrap_or(0);
        metrics.set_outbox_failing_rows(org.as_str(), failing_rows);
        let failing_events = events.remove(org.as_str()).unwrap_or(0);
        metrics.set_trigger_events_failing(org.as_str(), failing_events);
    }
    // Rows of orgs no longer listed still count, so they cannot fail unseen.
    for (org_id, count) in failing {
        metrics.set_outbox_failing_rows(&org_id, count);
    }
    let _ = tx.commit().await;
    for org in &orgs {
        let pending = daimyo_workflow::TriggerConsumer::pending(&state.nats, org).await;
        metrics.set_trigger_pending(org.as_str(), i64::try_from(pending).unwrap_or(i64::MAX));
    }
}
