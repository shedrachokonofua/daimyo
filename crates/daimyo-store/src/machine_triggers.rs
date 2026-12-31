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
    /// NATS subject pattern under `daimyo.<org>.ext.` (empty when `source` is non-NATS).
    pub subject: String,
    /// CEL filter over `event`, `data` and `input`.
    pub filter: Option<String>,
}

/// Extended subscription row including typed source, fencing, and policy fields.
#[derive(Clone, Debug, PartialEq, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionDetail {
    /// The subscribing machine instance.
    pub instance_id: String,
    /// Its name, unique per instance.
    pub name: String,
    /// NATS subject shorthand (empty for non-NATS typed sources).
    pub subject: String,
    /// Optional typed `TriggerSource` JSON.
    pub source: Option<Value>,
    /// CEL filter over `event`, `data` and `input`.
    pub filter: Option<String>,
    /// Fencing generation.
    pub generation: i64,
    /// Config revision.
    pub revision: i64,
    /// Optional `HeartbeatPolicy` JSON.
    pub policy: Option<Value>,
    /// Subscription status (`active`, `paused`, `degraded`, `expired`, `deleted`).
    pub status: String,
    /// Opaque resume cursor.
    pub cursor: Option<String>,
    /// Explicit degraded reason, if any.
    pub degraded_reason: Option<String>,
    /// Optional expiry deadline.
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Owner principal JSON (used to authorize non-NATS reads).
    pub owner_principal: Option<Value>,
}

/// Creates or replaces a subscription with optional typed source, policy, and
/// owner principal. Bumps `generation` when source identity or owner changes.
#[allow(clippy::too_many_arguments)]
pub async fn put_extended(
    conn: &mut PgConnection,
    org: &str,
    instance_id: &str,
    name: &str,
    subject: &str,
    source: Option<&Value>,
    filter: Option<&str>,
    policy: Option<&Value>,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    owner_principal: Option<&Value>,
    by: &str,
    max: i64,
) -> Result<bool> {
    let name_clean = crate::jsonb::text(name);
    let held: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_trigger_subscriptions WHERE instance_id = $1 AND name <> $2 AND status <> 'deleted'",
    )
    .bind(instance_id)
    .bind(name_clean.as_ref())
    .fetch_one(&mut *conn)
    .await?;
    if held >= max {
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO machine_trigger_subscriptions ( \
            instance_id, name, org_id, subject, source, filter, policy, expires_at, \
            owner_principal, created_by, status \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'active') \
         ON CONFLICT (instance_id, name) DO UPDATE \
         SET generation = CASE \
               WHEN machine_trigger_subscriptions.source IS DISTINCT FROM EXCLUDED.source \
                 OR machine_trigger_subscriptions.subject IS DISTINCT FROM EXCLUDED.subject \
                 OR machine_trigger_subscriptions.owner_principal IS DISTINCT FROM EXCLUDED.owner_principal \
               THEN machine_trigger_subscriptions.generation + 1 \
               ELSE machine_trigger_subscriptions.generation END, \
             revision = machine_trigger_subscriptions.revision + 1, \
             subject = EXCLUDED.subject, \
             source = EXCLUDED.source, \
             filter = EXCLUDED.filter, \
             policy = EXCLUDED.policy, \
             expires_at = EXCLUDED.expires_at, \
             owner_principal = EXCLUDED.owner_principal, \
             created_by = EXCLUDED.created_by, \
             status = 'active', \
             degraded_reason = NULL",
    )
    .bind(instance_id)
    .bind(name_clean.as_ref())
    .bind(org)
    .bind(crate::jsonb::text(subject).as_ref())
    .bind(source)
    .bind(crate::jsonb::text_opt(filter).as_deref())
    .bind(policy)
    .bind(expires_at)
    .bind(owner_principal)
    .bind(by)
    .execute(conn)
    .await?;
    Ok(true)
}

/// Lists detailed subscriptions for `instance`.
pub async fn list_detailed(
    conn: &mut PgConnection,
    instance: &str,
) -> Result<Vec<SubscriptionDetail>> {
    Ok(sqlx::query_as(
        "SELECT instance_id, name, subject, source, filter, generation, revision, policy, \
                status, cursor, degraded_reason, expires_at, owner_principal \
         FROM machine_trigger_subscriptions \
         WHERE instance_id = $1 AND status <> 'deleted' ORDER BY name",
    )
    .bind(instance)
    .fetch_all(conn)
    .await?)
}

/// Transfers active subscriptions from `from_instance` to `to_instance` during
/// explicit Machine continuation (P2), fencing the predecessor's generation.
pub async fn transfer_subscriptions(
    conn: &mut PgConnection,
    from_instance: &str,
    to_instance: &str,
) -> Result<u64> {
    let copied = sqlx::query(
        "INSERT INTO machine_trigger_subscriptions ( \
            instance_id, name, org_id, subject, source, filter, generation, revision, \
            policy, status, cursor, degraded_reason, expires_at, owner_principal, created_by \
         ) \
         SELECT $2, name, org_id, subject, source, filter, generation + 1, revision, \
                policy, status, cursor, degraded_reason, expires_at, owner_principal, created_by \
         FROM machine_trigger_subscriptions \
         WHERE instance_id = $1 AND status <> 'deleted' \
         ON CONFLICT (instance_id, name) DO NOTHING",
    )
    .bind(from_instance)
    .bind(to_instance)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    sqlx::query(
        "UPDATE machine_trigger_subscriptions \
         SET status = 'deleted', generation = generation + 1 \
         WHERE instance_id = $1 AND status <> 'deleted'",
    )
    .bind(from_instance)
    .execute(conn)
    .await?;
    Ok(copied)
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
         WHERE t.org_id = $1 AND i.status = 'active' AND t.status IN ('active','degraded') \
           AND t.source IS NULL AND t.subject <> '' \
         ORDER BY t.instance_id, t.name",
    )
    .bind(org)
    .fetch_all(conn)
    .await?)
}

/// Active NATS-typed subscriptions (`source IS NULL` or `source->>'kind' = 'nats'`)
/// of active machines in `org`, excluding expired rows.
pub async fn active_nats_all(conn: &mut PgConnection, org: &str) -> Result<Vec<Subscription>> {
    Ok(sqlx::query_as(
        "SELECT t.instance_id, t.name, \
                COALESCE(NULLIF(t.subject, ''), t.source->>'subject', '') AS subject, \
                t.filter \
         FROM machine_trigger_subscriptions t \
         JOIN machine_instances i ON i.id = t.instance_id \
         WHERE t.org_id = $1 AND i.status = 'active' AND t.status IN ('active','degraded') \
           AND (t.expires_at IS NULL OR t.expires_at > now()) \
           AND (t.source IS NULL OR t.source->>'kind' = 'nats') \
           AND COALESCE(NULLIF(t.subject, ''), t.source->>'subject', '') <> '' \
         ORDER BY t.instance_id, t.name",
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
