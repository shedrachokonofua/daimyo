//! Queries over `mcp_event_subscriptions` and `mcp_webhook_verifications` (SEP-3415).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::{PgConnection, PgRow};

use crate::error::Result;
use crate::jsonb;

/// Work-wake topic for MCP webhook subscription changes.
pub const WAKE_TOPIC: &str = "mcp_webhooks";

/// One persisted MCP webhook event subscription.
#[derive(Clone, Debug, PartialEq)]
pub struct McpEventSubscriptionRow {
    /// Deterministic subscription id (`sub_<16 hex>`).
    pub id: String,
    /// Owning organization.
    pub org_id: String,
    /// Principal subject (`Principal::sub()`).
    pub principal_sub: String,
    /// Serialized `Principal` for periodic Cedar re-authorization.
    pub principal_json: Value,
    /// HTTPS callback URL receiving Standard Webhooks deliveries.
    pub callback_url: String,
    /// Event catalog name (e.g. `task.events`).
    pub event_name: String,
    /// Raw arguments JSON object supplied by the client.
    pub arguments: Value,
    /// Canonicalized JSON string of `arguments`, part of the unique key.
    pub canonical_args: String,
    /// Current `whsec_...` signing secret.
    pub secret: String,
    /// Previous `whsec_...` secret kept during a rotation grace window.
    pub previous_secret: Option<String>,
    /// When dual-signing with `previous_secret` ends.
    pub previous_secret_until: Option<DateTime<Utc>>,
    /// Safe-to-persist delivery watermark cursor.
    pub cursor: String,
    /// Whether the worker is actively delivering events (`false` when suspended).
    pub active: bool,
    /// Timestamp of the last successful HTTP 2xx webhook delivery.
    pub last_delivery_at: Option<DateTime<Utc>>,
    /// Category or summary of the last delivery error.
    pub last_error: Option<String>,
    /// Timestamp when the current consecutive failure streak started.
    pub failed_since: Option<DateTime<Utc>>,
    /// When the subscription expires if not refreshed (`None` = no expiry).
    pub expires_at: Option<DateTime<Utc>>,
    /// When the subscription was first created.
    pub created_at: DateTime<Utc>,
    /// When the subscription row was last updated.
    pub updated_at: DateTime<Utc>,
}

/// Delivery health snapshot observed before an idempotent refresh reactivates a subscription.
#[derive(Clone, Debug, PartialEq)]
pub struct PriorDeliveryStatus {
    /// Whether the subscription was active before this refresh.
    pub active: bool,
    /// Last successful delivery timestamp before this refresh.
    pub last_delivery_at: Option<DateTime<Utc>>,
    /// Last delivery error before this refresh.
    pub last_error: Option<String>,
    /// Start of the failing streak before this refresh, if failing.
    pub failed_since: Option<DateTime<Utc>>,
}

/// Result of [`upsert`]: the stored row plus the pre-refresh delivery status if it already existed.
#[derive(Clone, Debug, PartialEq)]
pub struct UpsertOutcome {
    /// The created or refreshed subscription row.
    pub subscription: McpEventSubscriptionRow,
    /// Present when this call refreshed an existing subscription.
    pub prior_status: Option<PriorDeliveryStatus>,
}

/// Parameters for creating or refreshing a webhook subscription.
#[derive(Clone, Debug)]
pub struct UpsertMcpSubscription {
    /// Deterministic subscription id (`sub_<16 hex>`).
    pub id: String,
    /// Owning org id.
    pub org_id: String,
    /// Principal subject (`Principal::sub()`).
    pub principal_sub: String,
    /// Serialized `Principal`.
    pub principal_json: Value,
    /// HTTPS callback URL.
    pub callback_url: String,
    /// Event catalog name.
    pub event_name: String,
    /// Arguments JSON object.
    pub arguments: Value,
    /// Canonical JSON representation of `arguments`.
    pub canonical_args: String,
    /// New `whsec_...` signing secret.
    pub secret: String,
    /// Dual-sign grace deadline when rotating an existing subscription's secret.
    pub secret_grace_until: DateTime<Utc>,
    /// Initial cursor when creating a new subscription.
    pub initial_cursor: String,
    /// Explicit cursor to reposition to on refresh; `None` keeps the existing cursor.
    pub reposition_cursor: Option<String>,
    /// New expiry timestamp (`None` means no expiry).
    pub expires_at: Option<DateTime<Utc>>,
}

macro_rules! cols {
    () => {
        "id, org_id, principal_sub, principal_json, callback_url, \
         event_name, arguments, canonical_args, secret, previous_secret, previous_secret_until, \
         cursor, active, last_delivery_at, last_error, failed_since, expires_at, created_at, updated_at"
    };
}

fn decode_row(row: &PgRow) -> Result<McpEventSubscriptionRow> {
    Ok(McpEventSubscriptionRow {
        id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        principal_sub: row.try_get("principal_sub")?,
        principal_json: row.try_get("principal_json")?,
        callback_url: row.try_get("callback_url")?,
        event_name: row.try_get("event_name")?,
        arguments: row.try_get("arguments")?,
        canonical_args: row.try_get("canonical_args")?,
        secret: row.try_get("secret")?,
        previous_secret: row.try_get("previous_secret")?,
        previous_secret_until: row.try_get("previous_secret_until")?,
        cursor: row.try_get("cursor")?,
        active: row.try_get("active")?,
        last_delivery_at: row.try_get("last_delivery_at")?,
        last_error: row.try_get("last_error")?,
        failed_since: row.try_get("failed_since")?,
        expires_at: row.try_get("expires_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

/// Reads one subscription by its canonical key.
pub async fn get_by_key(
    conn: &mut PgConnection,
    org_id: &str,
    principal_sub: &str,
    callback_url: &str,
    event_name: &str,
    canonical_args: &str,
) -> Result<Option<McpEventSubscriptionRow>> {
    let row = sqlx::query(concat!(
        "SELECT ",
        cols!(),
        " FROM mcp_event_subscriptions \
          WHERE org_id = $1 AND principal_sub = $2 AND callback_url = $3 \
            AND event_name = $4 AND canonical_args = $5"
    ))
    .bind(org_id)
    .bind(principal_sub)
    .bind(callback_url)
    .bind(event_name)
    .bind(canonical_args)
    .fetch_optional(conn)
    .await?;
    row.as_ref().map(decode_row).transpose()
}

/// Reads one subscription by id.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<McpEventSubscriptionRow>> {
    let row = sqlx::query(concat!(
        "SELECT ",
        cols!(),
        " FROM mcp_event_subscriptions WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?;
    row.as_ref().map(decode_row).transpose()
}

/// Counts non-expired subscriptions currently held by `(org_id, principal_sub)`.
pub async fn count_for_principal(
    conn: &mut PgConnection,
    org_id: &str,
    principal_sub: &str,
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM mcp_event_subscriptions \
         WHERE org_id = $1 AND principal_sub = $2 \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(org_id)
    .bind(principal_sub)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Creates a new subscription or idempotently refreshes an existing one.
///
/// On refresh:
/// - captures the pre-refresh delivery health into [`UpsertOutcome::prior_status`];
/// - reactivates a suspended subscription (`active = true`, clears `failed_since`);
/// - rotates `secret`, preserving the old secret in `previous_secret` until `secret_grace_until`;
/// - keeps the existing `cursor` unless `reposition_cursor` is `Some`.
pub async fn upsert(
    conn: &mut PgConnection,
    input: &UpsertMcpSubscription,
) -> Result<UpsertOutcome> {
    let existing = sqlx::query(concat!(
        "SELECT ",
        cols!(),
        " FROM mcp_event_subscriptions \
          WHERE org_id = $1 AND principal_sub = $2 AND callback_url = $3 \
            AND event_name = $4 AND canonical_args = $5 \
          FOR UPDATE"
    ))
    .bind(&input.org_id)
    .bind(&input.principal_sub)
    .bind(&input.callback_url)
    .bind(&input.event_name)
    .bind(&input.canonical_args)
    .fetch_optional(&mut *conn)
    .await?
    .as_ref()
    .map(decode_row)
    .transpose()?;

    if let Some(existing) = existing {
        let prior_status = PriorDeliveryStatus {
            active: existing.active,
            last_delivery_at: existing.last_delivery_at,
            last_error: existing.last_error.clone(),
            failed_since: existing.failed_since,
        };
        let (previous_secret, previous_secret_until) = if existing.secret != input.secret {
            (
                Some(existing.secret.clone()),
                Some(input.secret_grace_until),
            )
        } else {
            (
                existing.previous_secret.clone(),
                existing.previous_secret_until,
            )
        };
        let next_cursor = input
            .reposition_cursor
            .as_deref()
            .unwrap_or(existing.cursor.as_str());
        let next_cursor = jsonb::text(next_cursor);
        let row = sqlx::query(concat!(
            "UPDATE mcp_event_subscriptions \
             SET principal_json = $2, arguments = $3, secret = $4, \
                 previous_secret = $5, previous_secret_until = $6, \
                 cursor = $7, active = true, failed_since = NULL, \
                 expires_at = $8, updated_at = now() \
             WHERE id = $1 \
             RETURNING ",
            cols!()
        ))
        .bind(&existing.id)
        .bind(jsonb::value(&input.principal_json)?.as_ref())
        .bind(jsonb::value(&input.arguments)?.as_ref())
        .bind(&input.secret)
        .bind(previous_secret)
        .bind(previous_secret_until)
        .bind(next_cursor.as_ref())
        .bind(input.expires_at)
        .fetch_one(&mut *conn)
        .await?;
        let subscription = decode_row(&row)?;
        crate::log_wake::notify_work(conn, WAKE_TOPIC).await?;
        return Ok(UpsertOutcome {
            subscription,
            prior_status: Some(prior_status),
        });
    }

    let row = sqlx::query(concat!(
        "INSERT INTO mcp_event_subscriptions ( \
             id, org_id, principal_sub, principal_json, callback_url, \
             event_name, arguments, canonical_args, secret, cursor, active, expires_at \
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, true, $11) \
         RETURNING ",
        cols!()
    ))
    .bind(&input.id)
    .bind(&input.org_id)
    .bind(&input.principal_sub)
    .bind(jsonb::value(&input.principal_json)?.as_ref())
    .bind(&input.callback_url)
    .bind(&input.event_name)
    .bind(jsonb::value(&input.arguments)?.as_ref())
    .bind(&input.canonical_args)
    .bind(&input.secret)
    .bind(jsonb::text(&input.initial_cursor).as_ref())
    .bind(input.expires_at)
    .fetch_one(&mut *conn)
    .await?;
    let subscription = decode_row(&row)?;
    crate::log_wake::notify_work(conn, WAKE_TOPIC).await?;
    Ok(UpsertOutcome {
        subscription,
        prior_status: None,
    })
}

/// Deletes a subscription by its canonical key, returning the removed row if found.
pub async fn delete_by_key(
    conn: &mut PgConnection,
    org_id: &str,
    principal_sub: &str,
    callback_url: &str,
    event_name: &str,
    canonical_args: &str,
) -> Result<Option<McpEventSubscriptionRow>> {
    let row = sqlx::query(concat!(
        "DELETE FROM mcp_event_subscriptions \
         WHERE org_id = $1 AND principal_sub = $2 AND callback_url = $3 \
           AND event_name = $4 AND canonical_args = $5 \
         RETURNING ",
        cols!()
    ))
    .bind(org_id)
    .bind(principal_sub)
    .bind(callback_url)
    .bind(event_name)
    .bind(canonical_args)
    .fetch_optional(&mut *conn)
    .await?;
    let removed = row.as_ref().map(decode_row).transpose()?;
    if removed.is_some() {
        crate::log_wake::notify_work(conn, WAKE_TOPIC).await?;
    }
    Ok(removed)
}

/// Deletes a subscription by id (e.g. after sending `terminated` on access revocation).
pub async fn delete_by_id(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let res = sqlx::query("DELETE FROM mcp_event_subscriptions WHERE id = $1")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(res.rows_affected() > 0)
}

/// Lists all active, non-expired subscriptions across orgs (engine role).
pub async fn list_active(conn: &mut PgConnection) -> Result<Vec<McpEventSubscriptionRow>> {
    let rows = sqlx::query(concat!(
        "SELECT ",
        cols!(),
        " FROM mcp_event_subscriptions \
          WHERE active = true AND (expires_at IS NULL OR expires_at > now()) \
          ORDER BY created_at ASC"
    ))
    .fetch_all(conn)
    .await?;
    rows.iter().map(decode_row).collect()
}

/// Deletes expired subscriptions whose `expires_at <= now()`.
pub async fn reap_expired(conn: &mut PgConnection) -> Result<u64> {
    let res = sqlx::query(
        "DELETE FROM mcp_event_subscriptions \
         WHERE expires_at IS NOT NULL AND expires_at <= now()",
    )
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Advances the persisted watermark cursor and records a successful delivery.
pub async fn record_delivery_success(
    conn: &mut PgConnection,
    id: &str,
    new_cursor: &str,
    delivered_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE mcp_event_subscriptions \
         SET cursor = $2, \
             last_delivery_at = $3, \
             last_error = NULL, \
             failed_since = NULL, \
             previous_secret = CASE \
                 WHEN previous_secret_until IS NOT NULL AND previous_secret_until <= now() \
                 THEN NULL ELSE previous_secret END, \
             previous_secret_until = CASE \
                 WHEN previous_secret_until IS NOT NULL AND previous_secret_until <= now() \
                 THEN NULL ELSE previous_secret_until END, \
             updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(new_cursor)
    .bind(delivered_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// Advances the persisted watermark cursor without touching delivery timestamps
/// (e.g. after skipping a non-retryable `410`/`413` or filtered-out occurrence).
pub async fn advance_cursor(conn: &mut PgConnection, id: &str, new_cursor: &str) -> Result<()> {
    sqlx::query(
        "UPDATE mcp_event_subscriptions \
         SET cursor = $2, updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(new_cursor)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records a delivery failure and optionally suspends the subscription (`active = false`).
pub async fn record_delivery_failure(
    conn: &mut PgConnection,
    id: &str,
    error: &str,
    failed_at: DateTime<Utc>,
    suspend: bool,
) -> Result<()> {
    sqlx::query(
        "UPDATE mcp_event_subscriptions \
         SET last_error = $2, \
             failed_since = COALESCE(failed_since, $3), \
             active = CASE WHEN $4 THEN false ELSE active END, \
             updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(jsonb::text(error).as_ref())
    .bind(failed_at)
    .bind(suspend)
    .execute(conn)
    .await?;
    Ok(())
}

/// Returns whether `(org_id, principal_sub, callback_url)` has a fresh cached verification.
pub async fn is_endpoint_verified(
    conn: &mut PgConnection,
    org_id: &str,
    principal_sub: &str,
    callback_url: &str,
) -> Result<bool> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM mcp_webhook_verifications \
             WHERE org_id = $1 AND principal_sub = $2 AND callback_url = $3 \
               AND expires_at > now() \
         )",
    )
    .bind(org_id)
    .bind(principal_sub)
    .bind(callback_url)
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

/// Caches successful endpoint verification for `(org_id, principal_sub, callback_url)`.
pub async fn record_endpoint_verified(
    conn: &mut PgConnection,
    org_id: &str,
    principal_sub: &str,
    callback_url: &str,
    expires_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO mcp_webhook_verifications (org_id, principal_sub, callback_url, verified_at, expires_at) \
         VALUES ($1, $2, $3, now(), $4) \
         ON CONFLICT (org_id, principal_sub, callback_url) \
         DO UPDATE SET verified_at = now(), expires_at = EXCLUDED.expires_at",
    )
    .bind(org_id)
    .bind(principal_sub)
    .bind(callback_url)
    .bind(expires_at)
    .execute(conn)
    .await?;
    Ok(())
}
