//! Queries over the `a2a_contexts` table (§14.2).
//!
//! An A2A client picks its own `contextId`; the facade maps a context id that
//! is not a session id onto the session it created for it, per org, agent and
//! principal. [`claim`] records the mapping on first use and returns the
//! session that won when two first messages race; [`context_for`] is the
//! reverse lookup that echoes the client's context id.

use sqlx::postgres::PgConnection;

use crate::error::Result;

/// The session a principal's context id maps to on one agent, if any.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    principal: &str,
    context_id: &str,
) -> Result<Option<String>> {
    let row = sqlx::query_scalar!(
        r#"
        SELECT session_id
        FROM a2a_contexts
        WHERE org_id = $1 AND agent = $2 AND principal = $3 AND context_id = $4
        "#,
        org_id,
        agent,
        principal,
        context_id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Maps `context_id` to `session_id` unless it already maps somewhere.
///
/// Returns the session the context id maps to after the call: `session_id`
/// when this call recorded it, else the session an earlier call recorded.
pub async fn claim(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    principal: &str,
    context_id: &str,
    session_id: &str,
) -> Result<String> {
    sqlx::query!(
        r#"
        INSERT INTO a2a_contexts (org_id, agent, principal, context_id, session_id)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (org_id, agent, principal, context_id) DO NOTHING
        "#,
        org_id,
        agent,
        principal,
        context_id,
        session_id
    )
    .execute(&mut *conn)
    .await?;
    // A separate statement: under read committed it sees the row a racing
    // first message committed while this insert waited on it.
    let row = sqlx::query_scalar!(
        r#"
        SELECT session_id
        FROM a2a_contexts
        WHERE org_id = $1 AND agent = $2 AND principal = $3 AND context_id = $4
        "#,
        org_id,
        agent,
        principal,
        context_id
    )
    .fetch_one(conn)
    .await?;
    Ok(row)
}

/// The client context id a session was created for, if a mapping made it.
pub async fn context_for(
    conn: &mut PgConnection,
    org_id: &str,
    session_id: &str,
) -> Result<Option<String>> {
    let row = sqlx::query_scalar!(
        r#"
        SELECT context_id
        FROM a2a_contexts
        WHERE org_id = $1 AND session_id = $2
        "#,
        org_id,
        session_id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row)
}
