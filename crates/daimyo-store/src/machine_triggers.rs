//! External trigger subscriptions of machines (INV-TRIG-1).

use serde::Serialize;
use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;

/// One subscription.
#[derive(Clone, Debug, PartialEq, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct Subscription {
    /// The subscribing machine instance.
    pub instance_id: String,
    /// Its name, unique per instance.
    pub name: String,
    /// NATS subject pattern under `daimyo.<org>.ext.`.
    pub subject: String,
    /// CEL filter over `event`, `data` and `input`.
    pub filter: Option<String>,
}

/// Creates or replaces a subscription. Returns `false` (and changes
/// nothing) when a new name would take the instance past `max`.
pub async fn put(
    conn: &mut PgConnection,
    org: &str,
    sub: &Subscription,
    by: &str,
    max: i64,
) -> Result<bool> {
    let name = crate::jsonb::text(&sub.name);
    let held: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_trigger_subscriptions WHERE instance_id = $1 AND name <> $2",
    )
    .bind(&sub.instance_id)
    .bind(name.as_ref())
    .fetch_one(&mut *conn)
    .await?;
    if held >= max {
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO machine_trigger_subscriptions (instance_id, name, org_id, subject, filter, created_by) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (instance_id, name) DO UPDATE \
         SET subject = EXCLUDED.subject, filter = EXCLUDED.filter, created_by = EXCLUDED.created_by",
    )
    .bind(&sub.instance_id)
    .bind(name.as_ref())
    .bind(org)
    .bind(crate::jsonb::text(&sub.subject).as_ref())
    .bind(crate::jsonb::text_opt(sub.filter.as_deref()).as_deref())
    .bind(by)
    .execute(conn)
    .await?;
    Ok(true)
}

/// Removes a subscription; whether it existed.
pub async fn delete(conn: &mut PgConnection, instance: &str, name: &str) -> Result<bool> {
    Ok(sqlx::query(
        "DELETE FROM machine_trigger_subscriptions WHERE instance_id = $1 AND name = $2",
    )
    .bind(instance)
    .bind(crate::jsonb::text(name).as_ref())
    .execute(conn)
    .await?
    .rows_affected()
        > 0)
}

/// An instance's subscriptions, by name.
pub async fn list(conn: &mut PgConnection, instance: &str) -> Result<Vec<Subscription>> {
    Ok(sqlx::query_as(
        "SELECT instance_id, name, subject, filter FROM machine_trigger_subscriptions \
         WHERE instance_id = $1 ORDER BY name",
    )
    .bind(instance)
    .fetch_all(conn)
    .await?)
}

/// The subscriptions of the org's active machines.
pub async fn active(conn: &mut PgConnection, org: &str) -> Result<Vec<Subscription>> {
    Ok(sqlx::query_as(
        "SELECT t.instance_id, t.name, t.subject, t.filter FROM machine_trigger_subscriptions t \
         JOIN machine_instances i ON i.id = t.instance_id \
         WHERE t.org_id = $1 AND i.status = 'active' ORDER BY t.instance_id, t.name",
    )
    .bind(org)
    .fetch_all(conn)
    .await?)
}

/// An active instance's current `data` and `input`, for filters; `None`
/// once it is no longer active.
pub async fn scope_of(conn: &mut PgConnection, instance: &str) -> Result<Option<(Value, Value)>> {
    Ok(sqlx::query_as(
        "SELECT COALESCE(snapshot->'data', '{}'::jsonb), COALESCE(snapshot->'input', 'null'::jsonb) \
         FROM machine_instances WHERE id = $1 AND status = 'active'",
    )
    .bind(instance)
    .fetch_optional(conn)
    .await?)
}
