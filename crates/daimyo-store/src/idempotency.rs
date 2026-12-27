//! Queries over the `idempotency_keys` table (§8.2).
//!
//! Keys are scoped by `(org, scope, principal, key)`. Task admission claims
//! keys per principal and binds each to a hash of the request it admitted;
//! the other scopes (`sandbox`, `workflow_runs`, `sessions` and session-turn
//! tasks) record keys without a principal, which is the empty string.

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// Looks up the resource an idempotency key already created.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    scope: &str,
    key: &str,
) -> Result<Option<String>> {
    let key = crate::jsonb::text(key);
    let row = sqlx::query_scalar!(
        r#"
        SELECT resource_id
        FROM idempotency_keys
        WHERE org_id = $1 AND scope = $2 AND principal = '' AND key = $3
        "#,
        org_id,
        scope,
        key.as_ref()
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
    let key = crate::jsonb::text(key);
    let resource_id = crate::jsonb::text(resource_id);
    sqlx::query!(
        r#"
        INSERT INTO idempotency_keys (org_id, scope, principal, key, resource_id)
        VALUES ($1, $2, '', $3, $4)
        ON CONFLICT (org_id, scope, principal, key) DO NOTHING
        "#,
        org_id,
        scope,
        key.as_ref(),
        resource_id.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// One principal's idempotency key in one org and scope.
#[derive(Clone, Copy, Debug)]
pub struct KeyRef<'a> {
    /// The org the key lives in.
    pub org_id: &'a str,
    /// The kind of resource the key creates, such as `tasks`.
    pub scope: &'a str,
    /// The `sub` of the principal that sent the key.
    pub principal: &'a str,
    /// The key itself.
    pub key: &'a str,
}

/// What [`claim`] found under a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Claim {
    /// This transaction now holds the key, bound to the resource it named.
    Owned,
    /// An earlier request holds the key.
    Held {
        /// The resource that request created.
        resource_id: String,
        /// The hash of that request; `None` for keys recorded before hashes were.
        request_hash: Option<String>,
    },
}

/// One row returned by [`lookup_by_digest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionLookupRow {
    /// The scope (`tasks`, `sessions`, `swarms`, `swarm-messages`).
    pub scope: String,
    /// The created resource id (or encoded payload for `swarm-messages`).
    pub resource_id: String,
    /// Canonical SHA-256 hex digest of the admitted request body.
    pub request_hash: Option<String>,
}

/// Lowercase 64-char hex SHA-256 digest of a raw idempotency key.
pub fn key_digest(key: &str) -> String {
    hex::encode(Sha256::digest(key.as_bytes()))
}

/// Claims `key` for a resource this transaction is about to create.
///
/// Insert-or-fetch on the key's primary key, before the resource exists: a
/// concurrent claim of the same key waits on the uncommitted row, then either
/// finds it ([`Claim::Held`]) or, when the first transaction rolled back or
/// [`release`]d the key, claims it itself. So exactly one request creates the
/// resource and every other one is answered with it.
pub async fn claim(
    conn: &mut PgConnection,
    key: KeyRef<'_>,
    resource_id: &str,
    request_hash: &str,
) -> Result<Claim> {
    // The digest is of the client's own key: admission lookups send that.
    let digest = key_digest(key.key);
    let stored_key = crate::jsonb::text(key.key);
    let resource_id = crate::jsonb::text(resource_id);
    loop {
        let inserted: Option<String> = sqlx::query_scalar(
            r#"
            INSERT INTO idempotency_keys (org_id, scope, principal, key, resource_id, request_hash, key_digest)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (org_id, scope, principal, key) DO NOTHING
            RETURNING resource_id
            "#,
        )
        .bind(key.org_id)
        .bind(key.scope)
        .bind(key.principal)
        .bind(stored_key.as_ref())
        .bind(resource_id.as_ref())
        .bind(request_hash)
        .bind(&digest)
        .fetch_optional(&mut *conn)
        .await?;
        if inserted.is_some() {
            return Ok(Claim::Owned);
        }
        let held: Option<(String, Option<String>)> = sqlx::query_as(
            r#"
            SELECT resource_id, request_hash
            FROM idempotency_keys
            WHERE org_id = $1 AND scope = $2 AND principal = $3 AND key = $4
            "#,
        )
        .bind(key.org_id)
        .bind(key.scope)
        .bind(key.principal)
        .bind(stored_key.as_ref())
        .fetch_optional(&mut *conn)
        .await?;
        // `None`: the holder released the key between the two statements, so
        // it is free to claim again.
        if let Some((resource_id, request_hash)) = held {
            return Ok(Claim::Held {
                resource_id,
                request_hash,
            });
        }
    }
}

/// Reads an existing principal-scoped key together with its request hash
/// without inserting or locking (used for early replay before resolving a
/// moving endpoint).
pub async fn held_with_hash(
    conn: &mut PgConnection,
    key: KeyRef<'_>,
) -> Result<Option<(String, Option<String>)>> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        r#"
        SELECT resource_id, request_hash
        FROM idempotency_keys
        WHERE org_id = $1 AND scope = $2 AND principal = $3 AND key = $4
        "#,
    )
    .bind(key.org_id)
    .bind(key.scope)
    .bind(key.principal)
    .bind(crate::jsonb::text(key.key).as_ref())
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Read-only admission lookup by `(org_id, scope, principal, key_digest)` (§8.1, §8.3).
///
/// Queries the indexed `key_digest = $4` predicate first so populated rows take
/// a single index probe, falling back to `key_digest IS NULL` on miss until the
/// background backfill job populates pre-deploy rows (R3 New 4). For legacy
/// org-scoped swarm scopes (`swarms`, `swarm-messages`), also checks
/// `principal = ''` when no principal-scoped row exists; the engine still
/// enforces read authorization on the returned resource.
pub async fn lookup_by_digest(
    conn: &mut PgConnection,
    org_id: &str,
    scope: &str,
    principal: &str,
    key_digest_hex: &str,
) -> Result<Option<AdmissionLookupRow>> {
    if let Some(found) =
        lookup_by_digest_for_principal(conn, org_id, scope, principal, key_digest_hex).await?
    {
        return Ok(Some(found));
    }
    if matches!(scope, "swarms" | "swarm-messages") && !principal.is_empty() {
        return lookup_by_digest_for_principal(conn, org_id, scope, "", key_digest_hex).await;
    }
    Ok(None)
}

async fn lookup_by_digest_for_principal(
    conn: &mut PgConnection,
    org_id: &str,
    scope: &str,
    principal: &str,
    key_digest_hex: &str,
) -> Result<Option<AdmissionLookupRow>> {
    let indexed: Option<(String, String, Option<String>)> = sqlx::query_as(
        r#"
        SELECT scope, resource_id, request_hash
        FROM idempotency_keys
        WHERE org_id = $1
          AND scope = $2
          AND principal = $3
          AND key_digest = $4
        LIMIT 1
        "#,
    )
    .bind(org_id)
    .bind(scope)
    .bind(principal)
    .bind(key_digest_hex)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((scope, resource_id, request_hash)) = indexed {
        return Ok(Some(AdmissionLookupRow {
            scope,
            resource_id,
            request_hash,
        }));
    }
    let legacy: Option<(String, String, Option<String>)> = sqlx::query_as(
        r#"
        SELECT scope, resource_id, request_hash
        FROM idempotency_keys
        WHERE org_id = $1
          AND scope = $2
          AND principal = $3
          AND key_digest IS NULL
          AND encode(sha256(convert_to(key, 'UTF8')), 'hex') = $4
        LIMIT 1
        "#,
    )
    .bind(org_id)
    .bind(scope)
    .bind(principal)
    .bind(key_digest_hex)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(
        legacy.map(|(scope, resource_id, request_hash)| AdmissionLookupRow {
            scope,
            resource_id,
            request_hash,
        }),
    )
}

/// Backfills `key_digest` on up to `batch_size` pre-deploy `idempotency_keys`
/// rows (`WHERE key_digest IS NULL`) using `FOR UPDATE SKIP LOCKED` so callers
/// never block on an `AccessExclusiveLock` during deploy (R3 New 4).
///
/// Returns the number of rows updated in this batch (`0` means backfill is caught up).
pub async fn backfill_key_digest_batch(conn: &mut PgConnection, batch_size: i64) -> Result<u64> {
    let res = sqlx::query(
        r#"
        WITH batch AS (
            SELECT ctid
            FROM idempotency_keys
            WHERE key_digest IS NULL
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE idempotency_keys k
        SET key_digest = encode(sha256(convert_to(k.key, 'UTF8')), 'hex')
        FROM batch
        WHERE k.ctid = batch.ctid
        "#,
    )
    .bind(batch_size.max(1))
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Releases a key this transaction [`claim`]ed for `resource_id`.
///
/// A request that was refused (a quota or budget rejection) must not keep its
/// key, or a retry of it would be answered with the refusal forever.
pub async fn release(conn: &mut PgConnection, key: KeyRef<'_>, resource_id: &str) -> Result<()> {
    let stored_key = crate::jsonb::text(key.key);
    let resource_id = crate::jsonb::text(resource_id);
    sqlx::query!(
        r#"
        DELETE FROM idempotency_keys
        WHERE org_id = $1 AND scope = $2 AND principal = $3 AND key = $4 AND resource_id = $5
        "#,
        key.org_id,
        key.scope,
        key.principal,
        stored_key.as_ref(),
        resource_id.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The resource a principal's key under `scope` created, when the key is held.
///
/// Unlike [`claim`], this ignores the request the key was bound to. A caller
/// that re-attaches to what an earlier attempt created (a grader after a
/// restart) needs it even when the request's deadline has moved on.
pub async fn held(conn: &mut PgConnection, key: KeyRef<'_>) -> Result<Option<String>> {
    let stored_key = crate::jsonb::text(key.key);
    let row = sqlx::query_scalar!(
        r#"
        SELECT resource_id
        FROM idempotency_keys
        WHERE org_id = $1 AND scope = $2 AND principal = $3 AND key = $4
        "#,
        key.org_id,
        key.scope,
        key.principal,
        stored_key.as_ref()
    )
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// The hex SHA-256 of `request` in canonical JSON: object members sorted by
/// name, no whitespace. Two requests hash alike exactly when they are equal
/// JSON, whatever order their members were sent in.
pub fn request_hash(request: &Value) -> String {
    let mut hasher = Sha256::new();
    hash_canonical(&mut hasher, request);
    hex::encode(hasher.finalize())
}

fn hash_canonical(hasher: &mut Sha256, value: &Value) {
    match value {
        Value::Object(map) => {
            let mut members: Vec<(&String, &Value)> = map.iter().collect();
            members.sort_unstable_by_key(|(name, _)| *name);
            hasher.update(b"{");
            for (index, (name, member)) in members.into_iter().enumerate() {
                if index > 0 {
                    hasher.update(b",");
                }
                hasher.update(Value::from(name.as_str()).to_string().as_bytes());
                hasher.update(b":");
                hash_canonical(hasher, member);
            }
            hasher.update(b"}");
        }
        Value::Array(items) => {
            hasher.update(b"[");
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    hasher.update(b",");
                }
                hash_canonical(hasher, item);
            }
            hasher.update(b"]");
        }
        scalar => hasher.update(scalar.to_string().as_bytes()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_hash_ignores_member_order_but_not_values() {
        let a = json!({"agent": "echo", "input": {"x": [1, 2], "y": "z"}});
        let b = json!({"input": {"y": "z", "x": [1, 2]}, "agent": "echo"});
        let c = json!({"agent": "echo", "input": {"x": [2, 1], "y": "z"}});
        assert_eq!(request_hash(&a), request_hash(&b));
        assert_ne!(request_hash(&a), request_hash(&c));
        assert_eq!(request_hash(&a).len(), 64);
    }
}
