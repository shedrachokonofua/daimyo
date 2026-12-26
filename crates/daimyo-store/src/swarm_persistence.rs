//! Persistent swarms and member renewal (roadmap #19).

use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;

/// Records how a member was admitted.
pub async fn record_member(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    alias: &str,
    spec: &Value,
    principal: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO swarm_member_specs (swarm_id, org_id, alias, spec, principal) \
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (swarm_id, alias) DO UPDATE \
         SET spec = EXCLUDED.spec, principal = EXCLUDED.principal, renewal_error = NULL, renewal_failed_at = NULL, updated_at = now()",
    )
    .bind(swarm)
    .bind(org)
    .bind(alias)
    .bind(crate::jsonb::value(spec)?.as_ref())
    .bind(crate::jsonb::value(principal)?.as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Forgets a removed member: it is not renewed.
pub async fn forget_member(conn: &mut PgConnection, swarm: &str, alias: &str) -> Result<()> {
    sqlx::query("DELETE FROM swarm_member_specs WHERE swarm_id = $1 AND alias = $2")
        .bind(swarm)
        .bind(alias)
        .execute(conn)
        .await?;
    Ok(())
}

/// Marks a swarm persistent (or not).
pub async fn set(conn: &mut PgConnection, swarm: &str, persistent: bool) -> Result<()> {
    sqlx::query("UPDATE swarms SET persistent = $2, updated_at = now() WHERE id = $1")
        .bind(swarm)
        .bind(persistent)
        .execute(conn)
        .await?;
    Ok(())
}

/// Whether a swarm is persistent.
pub async fn is_persistent(conn: &mut PgConnection, swarm: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT persistent FROM swarms WHERE id = $1")
            .bind(swarm)
            .fetch_optional(conn)
            .await?
            .unwrap_or(false),
    )
}

/// Members of open persistent swarms with no open session under their
/// alias: `(swarm, alias, spec, principal)`.
pub async fn gaps(
    conn: &mut PgConnection,
    after: &(String, String),
    limit: i64,
) -> Result<Vec<(String, String, Value, Value)>> {
    Ok(sqlx::query_as(
        "SELECT m.swarm_id, m.alias, m.spec, m.principal FROM swarm_member_specs m \
         JOIN swarms w ON w.id = m.swarm_id AND w.persistent AND w.state = 'open' \
         WHERE NOT EXISTS (SELECT FROM sessions s WHERE s.swarm_id = m.swarm_id \
           AND s.swarm_alias = m.alias AND s.state <> 'closed') \
         AND (m.swarm_id, m.alias) > ($1, $2) ORDER BY m.swarm_id, m.alias LIMIT $3",
    )
    .bind(&after.0)
    .bind(&after.1)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Counts a renewal.
pub async fn renewed(conn: &mut PgConnection, swarm: &str, alias: &str) -> Result<()> {
    sqlx::query(
        "UPDATE swarm_member_specs SET renewals = renewals + 1, renewal_error = NULL, renewal_failed_at = NULL, updated_at = now() \
         WHERE swarm_id = $1 AND alias = $2",
    )
    .bind(swarm)
    .bind(alias)
    .execute(conn)
    .await?;
    Ok(())
}

/// Record only failures for an alias that still lacks a live session.
pub async fn renewal_failed(
    conn: &mut PgConnection,
    swarm: &str,
    alias: &str,
    kind: &str,
) -> Result<()> {
    sqlx::query("UPDATE swarm_member_specs m SET renewal_error=$3, renewal_failed_at=now()
        WHERE swarm_id=$1 AND alias=$2 AND NOT EXISTS (
          SELECT FROM sessions s WHERE s.swarm_id=m.swarm_id AND s.swarm_alias=m.alias AND s.state <> 'closed')")
        .bind(swarm).bind(alias).bind(kind).execute(conn).await?;
    Ok(())
}

/// Unresolved renewal errors, without admission specs or credentials.
#[derive(Clone, Debug, sqlx::FromRow, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RenewalFailure {
    /// Missing member.
    pub alias: String,
    /// Stable problem category.
    pub kind: String,
    /// Most recent failed attempt.
    pub failed_at: chrono::DateTime<chrono::Utc>,
}

/// Only open persistent swarms can have outstanding renewals.
pub async fn failures(conn: &mut PgConnection, swarm: &str) -> Result<Vec<RenewalFailure>> {
    Ok(sqlx::query_as(
        "SELECT m.alias, m.renewal_error AS kind, m.renewal_failed_at AS failed_at
        FROM swarm_member_specs m JOIN swarms w ON w.id=m.swarm_id
        WHERE m.swarm_id=$1 AND w.persistent AND w.state='open' AND m.renewal_error IS NOT NULL
          AND NOT EXISTS (SELECT FROM sessions s WHERE s.swarm_id=m.swarm_id
                          AND s.swarm_alias=m.alias AND s.state <> 'closed')
        ORDER BY m.alias",
    )
    .bind(swarm)
    .fetch_all(conn)
    .await?)
}

/// Work counters independent of the view's bounded inbox and journal samples.
#[derive(Clone, Debug, sqlx::FromRow, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    /// Last committed decision.
    pub last_decision_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Pending signal count.
    pub pending_signals: i64,
    /// Arrival time of the oldest pending signal.
    pub oldest_signal_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Approvals awaiting a decision.
    pub open_approvals: i64,
    /// A due timer, queued pump or pending effect is five minutes overdue.
    pub stalled: bool,
    /// Effects whose disposition is unknown.
    pub uncertain_effects: i64,
    /// Whether completion will close this swarm.
    pub close_on_machine_complete: bool,
}

/// Track overdue executable work separately from signals waiting for a future state.
pub async fn activity(conn: &mut PgConnection, swarm: &str) -> Result<Activity> {
    Ok(sqlx::query_as(
        "SELECT w.close_on_machine_complete,
            (SELECT created_at FROM machine_journal WHERE instance_id=m.id ORDER BY seq DESC LIMIT 1) AS last_decision_at,
            i.pending_signals, i.oldest_signal_at,
            (SELECT count(*) FROM approvals WHERE swarm_id=w.id AND state='open') AS open_approvals,
            (SELECT count(*) FROM machine_effects WHERE instance_id=m.id AND uncertain) AS uncertain_effects,
            w.state='open' AND m.id IS NOT NULL AND (
              (m.status='active' AND ((m.needs_pump AND m.updated_at < cutoff)
                OR EXISTS (SELECT FROM machine_timers WHERE instance_id=m.id AND due_at < cutoff)))
              OR EXISTS (SELECT FROM machine_effects WHERE instance_id=m.id AND status='pending' AND created_at < cutoff)
            ) AS stalled
         FROM swarms w LEFT JOIN machine_instances m ON m.host_kind='swarm' AND m.host_id=w.id
         CROSS JOIN (SELECT now() - interval '5 minutes' AS cutoff) t
         CROSS JOIN LATERAL (
            SELECT count(*) AS pending_signals, min(created_at) AS oldest_signal_at
            FROM machine_inbox WHERE instance_id=m.id AND status='pending' AND kind='signal'
         ) i WHERE w.id=$1"
    ).bind(swarm).fetch_one(conn).await?)
}
