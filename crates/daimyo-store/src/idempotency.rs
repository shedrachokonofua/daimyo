//! Queries over the `idempotency_keys` table (§8.2).

use sqlx::postgres::PgConnection;

use crate::error::Result;

/// Looks up the resource an idempotency key already created.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    scope: &str,
    key: &str,
) -> Result<Option<String>> {
    let row = sqlx::query_scalar!(
        r#"
        SELECT resource_id
        FROM idempotency_keys
        WHERE org_id = $1 AND scope = $2 AND key = $3
        "#,
        org_id,
        scope,
        key
    )
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Records an idempotency key; an existing key is left untouched.
pub async fn insert(
    conn: &mut PgConnection,
    org_id: &str,
    scope: &str,
    key: &str,
    resource_id: &str,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO idempotency_keys (org_id, scope, key, resource_id)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (org_id, scope, key) DO NOTHING
        "#,
        org_id,
        scope,
        key,
        resource_id
    )
    .execute(conn)
    .await?;
    Ok(())
}
