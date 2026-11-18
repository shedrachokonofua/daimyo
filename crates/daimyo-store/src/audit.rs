//! Queries over the append-only, hash-chained `audit` table (§15.2, Q6).
//!
//! Each org has its own chain. [`append`] serializes writers for one org with a
//! transaction-scoped advisory lock, so concurrent appends from separate
//! connections still produce a single linear chain.
//!
//! A record hashes as canonical JSON (RFC 8785 style: no whitespace, object
//! keys sorted recursively by UTF-16 code unit), so the hash does not depend
//! on map insertion order or on jsonb's key order when the row is read back.
//! Rows written before canonicalization (`chain_version` 1) are rehashed once
//! by [`rehash_legacy`] when the schema owner migrates.

use chrono::{DateTime, NaiveDate, SubsecRound, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgConnection;

use daimyo_types::events::{AUDIT_V1, CloudEvent, audit_subject};
use daimyo_types::ids::OrgName;

use crate::error::{Result, StoreError};

/// The `prev_hash` of the first record of an org's chain (Q6).
pub const GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// The `chain_version` of rows hashed over canonical JSON. Version 1 rows
/// hashed JSON in map insertion order and are rehashed by [`rehash_legacy`].
pub const CHAIN_VERSION: i16 = 2;

/// Rows read per query when verifying a whole org chain.
const VERIFY_PAGE: i64 = 1000;

/// A decision recorded in the audit log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// The action was permitted.
    Allow,
    /// The action was refused.
    Deny,
    /// The record is not an admission decision.
    NotApplicable,
}

impl Decision {
    /// The text stored in the `decision` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Decision::Allow => "allow",
            Decision::Deny => "deny",
            Decision::NotApplicable => "n/a",
        }
    }
}

/// What an audit record says happened, before the chain links it.
#[derive(Clone, Debug, PartialEq)]
pub struct AuditRecord {
    /// Org the action happened in.
    pub org: OrgName,
    /// `sub` of the principal that acted.
    pub principal: String,
    /// Delegation chain (RFC 8693), when the caller acted for someone else.
    pub act: Option<Value>,
    /// What was done, e.g. `agent::invoke`.
    pub action: String,
    /// The resource the action targeted.
    pub resource: String,
    /// Whether the action was allowed, denied, or not an admission decision.
    pub decision: Decision,
    /// Cedar policy ids that determined an admission decision.
    pub policy_ids: Vec<String>,
    /// Request id, when the action came from a request.
    pub request_id: Option<String>,
    /// Extra context; anything the chain should cover.
    pub detail: Value,
}
/// One row of the audit chain.
#[derive(Clone, Debug, PartialEq, serde::Serialize, sqlx::FromRow)]
pub struct AuditRow {
    /// Row id, the chain order within the table.
    pub id: i64,
    /// Org the record belongs to.
    #[sqlx(rename = "org_id")]
    pub org: String,
    /// When the record was written.
    pub ts: DateTime<Utc>,
    /// `sub` of the principal that acted.
    pub principal: String,
    /// Delegation chain, when present.
    pub act: Option<Value>,
    /// What was done.
    pub action: String,
    /// The resource the action targeted.
    pub resource: String,
    /// `allow`, `deny`, or `n/a`.
    pub decision: String,
    /// Cedar policy ids that determined an admission decision.
    pub policy_ids: Vec<String>,
    /// Request id, when the action came from a request.
    pub request_id: Option<String>,
    /// Extra context.
    pub detail: Value,
    /// Hash of the previous record of this org, or [`GENESIS_PREV_HASH`].
    pub prev_hash: String,
    /// Hash of this record (Q6).
    pub hash: String,
}

/// Where an org's audit chain stops verifying.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChainBreak {
    /// `rows[index]` does not link to the record before it.
    #[error("audit chain breaks at record {id} (index {index}): {reason}")]
    Broken {
        /// Position in the slice that was verified.
        index: usize,
        /// Id of the record that failed.
        id: i64,
        /// Why it failed.
        reason: &'static str,
    },
}

/// The outcome of verifying an org's whole chain with [`verify_org`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainReport {
    /// Records read, up to and including the first broken one.
    pub records: u64,
    /// The first record that does not link, with its index in the org's
    /// chain (0 is the org's first record); `None` when the chain verifies.
    pub broken: Option<ChainBreak>,
}

/// Appends a record to the org's chain and an `daimyo.audit.v1` outbox row.
///
/// Opens its own transaction on `conn` and holds `pg_advisory_xact_lock` on the
/// org until it commits, so the chain link is computed against the latest
/// committed record and no concurrent append can interleave (Q6). The lock and
/// the insert must share one transaction: an autocommit statement would release
/// the lock before the next statement ran.
pub async fn append(conn: &mut PgConnection, rec: &AuditRecord) -> Result<AuditRow> {
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    let row = append_locked(&mut tx, rec).await?;
    tx.commit().await?;
    Ok(row)
}

/// Appends a record inside the caller's transaction, joining it.
///
/// The chain serialization still holds: [`append_locked`] takes the org's
/// transaction-scoped advisory lock, which lives until the caller commits or
/// rolls back, so a rolled-back caller leaves no row behind.
pub async fn append_in(conn: &mut PgConnection, rec: &AuditRecord) -> Result<AuditRow> {
    append_locked(conn, rec).await
}

/// The body of [`append`], running inside an open transaction.
async fn append_locked(conn: &mut PgConnection, rec: &AuditRecord) -> Result<AuditRow> {
    // Serialize appends of this org until this transaction commits.
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtext($1))",
        format!("audit:{}", rec.org)
    )
    .execute(&mut *conn)
    .await?;

    // The org's newest row by one descent of `audit_org_id_idx` (org_id, id):
    // the row comparison and the two-column ordering fit no other index. The
    // plain `WHERE org_id = $1 ORDER BY id DESC LIMIT 1` gets a generic plan
    // that walks `audit_pkey` backwards and filters, which for an org idle
    // for days read a million rows while holding the lock above, so every
    // other request of that org timed out. The inner row is the newest at or
    // before the org's range; the outer filter drops it when it belongs to
    // an earlier org, which is an org with no records yet.
    let prev_hash: Option<String> = sqlx::query_scalar!(
        r#"
        SELECT hash AS "hash!" FROM (
            SELECT org_id, hash FROM audit
            WHERE (org_id, id) <= ($1, 9223372036854775807)
            ORDER BY org_id DESC, id DESC
            LIMIT 1
        ) AS newest
        WHERE org_id = $1
        "#,
        rec.org.as_str()
    )
    .fetch_optional(&mut *conn)
    .await?;
    let prev_hash = prev_hash.unwrap_or_else(|| GENESIS_PREV_HASH.to_owned());

    // PostgreSQL `timestamptz` stores microseconds, while the system clock can
    // report nanoseconds (Linux). Hashing the untruncated instant would chain
    // a `ts` the database cannot return, so every stored row would fail to
    // verify. Truncate to microseconds before hashing and inserting.
    let ts = Utc::now().round_subsecs(6);
    let decision = rec.decision.as_str();
    let detail = if rec.detail.is_null() {
        json!({})
    } else {
        rec.detail.clone()
    };
    let hash = chain_hash(&prev_hash, &canonical_record(&row_shape(rec, ts, &detail)));

    let id = sqlx::query_scalar!(
        r#"
        INSERT INTO audit (
            org_id, ts, principal, act, action, resource, decision, policy_ids,
            request_id, detail, prev_hash, hash, chain_version
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        RETURNING id
        "#,
        rec.org.as_str(),
        ts,
        &rec.principal,
        rec.act.clone(),
        &rec.action,
        &rec.resource,
        decision,
        &rec.policy_ids,
        rec.request_id.clone(),
        &detail,
        &prev_hash,
        &hash,
        CHAIN_VERSION
    )
    .fetch_one(&mut *conn)
    .await?;

    let row = AuditRow {
        id,
        org: rec.org.to_string(),
        ts,
        principal: rec.principal.clone(),
        act: rec.act.clone(),
        action: rec.action.clone(),
        resource: rec.resource.clone(),
        decision: decision.to_owned(),
        policy_ids: rec.policy_ids.clone(),
        request_id: rec.request_id.clone(),
        detail,
        prev_hash,
        hash,
    };

    let event = CloudEvent::new(
        format!("/orgs/{}", rec.org),
        format!("audit/{id}"),
        AUDIT_V1,
        id,
        serde_json::to_value(&row).expect("audit row is serializable"),
    );
    sqlx::query!(
        "INSERT INTO outbox (org_id, subject, event) VALUES ($1, $2, $3)",
        rec.org.as_str(),
        audit_subject(&rec.org),
        serde_json::to_value(&event).expect("event is serializable")
    )
    .execute(&mut *conn)
    .await?;

    Ok(row)
}

/// Lists one UTC day's records for an org, oldest first.
pub async fn list_day(
    conn: &mut PgConnection,
    org: &OrgName,
    day: NaiveDate,
) -> Result<Vec<AuditRow>> {
    let start = day
        .and_hms_opt(0, 0, 0)
        .expect("midnight is a valid time")
        .and_utc();
    let end = (day + chrono::Duration::days(1))
        .and_hms_opt(0, 0, 0)
        .expect("midnight is a valid time")
        .and_utc();
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, ts, principal, act, action, resource, decision,
               policy_ids, request_id, detail, prev_hash, hash
        FROM audit
        WHERE org_id = $1 AND ts >= $2 AND ts < $3
        ORDER BY id
        "#,
        org.as_str(),
        start,
        end
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| AuditRow {
            id: row.id,
            org: row.org_id,
            ts: row.ts,
            principal: row.principal,
            act: row.act,
            action: row.action,
            resource: row.resource,
            decision: row.decision,
            policy_ids: row.policy_ids,
            request_id: row.request_id,
            detail: row.detail,
            prev_hash: row.prev_hash,
            hash: row.hash,
        })
        .collect())
}

/// Checks that `rows` are one unbroken chain starting at the org's first
/// record, reporting the first record that does not link to the one before it.
pub fn verify(rows: &[AuditRow]) -> std::result::Result<(), ChainBreak> {
    verify_from(rows, GENESIS_PREV_HASH)
}

/// Checks a chain segment anchored on `prev_hash` — the `hash` of the record
/// written just before the segment, or [`GENESIS_PREV_HASH`] when the segment
/// starts at the org's first record. Reports the first record that does not
/// link, as its index in `rows` and its `audit.id`.
pub fn verify_from(rows: &[AuditRow], prev_hash: &str) -> std::result::Result<(), ChainBreak> {
    let mut prev_hash = prev_hash.to_owned();
    for (index, row) in rows.iter().enumerate() {
        if row.prev_hash != prev_hash {
            return Err(ChainBreak::Broken {
                index,
                id: row.id,
                reason: "prev_hash does not match the previous record",
            });
        }
        let expected = chain_hash(&row.prev_hash, &canonical_record(&row_shape_of(row)));
        if row.hash != expected {
            return Err(ChainBreak::Broken {
                index,
                id: row.id,
                reason: "hash does not match the record",
            });
        }
        prev_hash.clone_from(&row.hash);
    }
    Ok(())
}

/// The `hash` of the org's last record written strictly before `before`.
pub async fn last_hash_before(
    conn: &mut PgConnection,
    org: &OrgName,
    before: DateTime<Utc>,
) -> Result<Option<String>> {
    // Same single index descent as the append's lookup (see `append_locked`),
    // skipping the org's rows at or after `before`.
    let hash = sqlx::query_scalar(
        r#"
        SELECT hash FROM (
            SELECT org_id, hash FROM audit
            WHERE (org_id, id) <= ($1, 9223372036854775807) AND ts < $2
            ORDER BY org_id DESC, id DESC
            LIMIT 1
        ) AS newest
        WHERE org_id = $1
        "#,
    )
    .bind(org.as_str())
    .bind(before)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(hash)
}

/// Verifies `org`'s whole chain from its first record, reading it in pages so
/// memory stays bounded however long the chain is.
///
/// The report's break index counts from the org's first record, so it names
/// the same position whichever page the break falls in.
pub async fn verify_org(conn: &mut PgConnection, org: &OrgName) -> Result<ChainReport> {
    let mut prev_hash = GENESIS_PREV_HASH.to_owned();
    let mut after = 0_i64;
    let mut seen = 0_usize;
    loop {
        let rows: Vec<AuditRow> = sqlx::query_as(
            r#"
            SELECT id, org_id, ts, principal, act, action, resource, decision,
                   policy_ids, request_id, detail, prev_hash, hash
            FROM audit
            WHERE org_id = $1 AND id > $2
            ORDER BY id
            LIMIT $3
            "#,
        )
        .bind(org.as_str())
        .bind(after)
        .bind(VERIFY_PAGE)
        .fetch_all(&mut *conn)
        .await?;
        let Some(last) = rows.last() else {
            return Ok(ChainReport {
                records: seen as u64,
                broken: None,
            });
        };
        if let Err(ChainBreak::Broken { index, id, reason }) = verify_from(&rows, &prev_hash) {
            return Ok(ChainReport {
                records: (seen + index + 1) as u64,
                broken: Some(ChainBreak::Broken {
                    index: seen + index,
                    id,
                    reason,
                }),
            });
        }
        seen += rows.len();
        after = last.id;
        prev_hash.clone_from(&last.hash);
    }
}

/// Rehashes every org's chain from its first `chain_version` 1 record, the
/// rows hashed before canonical JSON (§15.2), and returns how many rows it
/// rewrote.
///
/// Runs as the table owner from [`crate::Store::migrate`]: it disables the
/// append-only trigger inside its own transaction, which also takes the
/// table's `ACCESS EXCLUSIVE` lock so no append interleaves. Rows before an
/// org's first version 1 record are left untouched. Once every row is
/// version 2 this is a single cheap query.
pub async fn rehash_legacy(conn: &mut PgConnection) -> Result<u64> {
    let pending: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM audit WHERE chain_version < $1)")
            .bind(CHAIN_VERSION)
            .fetch_one(&mut *conn)
            .await?;
    if !pending {
        return Ok(0);
    }
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    sqlx::query("ALTER TABLE audit DISABLE TRIGGER audit_append_only")
        .execute(&mut *tx)
        .await?;
    // Re-read under the table lock: an append may have landed since the check.
    let starts: Vec<(String, i64)> = sqlx::query_as(
        "SELECT org_id, min(id) FROM audit WHERE chain_version < $1 GROUP BY org_id",
    )
    .bind(CHAIN_VERSION)
    .fetch_all(&mut *tx)
    .await?;
    let mut rewritten = 0_u64;
    for (org, first) in starts {
        // The org's newest row before `first`, by the same single index
        // descent as the append's lookup (see `append_locked`).
        let anchor: Option<String> = sqlx::query_scalar(
            r#"
            SELECT hash FROM (
                SELECT org_id, hash FROM audit
                WHERE (org_id, id) < ($1, $2)
                ORDER BY org_id DESC, id DESC
                LIMIT 1
            ) AS newest
            WHERE org_id = $1
            "#,
        )
        .bind(&org)
        .bind(first)
        .fetch_optional(&mut *tx)
        .await?;
        let mut prev_hash = anchor.unwrap_or_else(|| GENESIS_PREV_HASH.to_owned());
        let rows: Vec<AuditRow> = sqlx::query_as(
            r#"
            SELECT id, org_id, ts, principal, act, action, resource, decision,
                   policy_ids, request_id, detail, prev_hash, hash
            FROM audit
            WHERE org_id = $1 AND id >= $2
            ORDER BY id
            "#,
        )
        .bind(&org)
        .bind(first)
        .fetch_all(&mut *tx)
        .await?;
        for row in rows {
            let hash = chain_hash(&prev_hash, &canonical_record(&row_shape_of(&row)));
            sqlx::query(
                "UPDATE audit SET prev_hash = $1, hash = $2, chain_version = $3 WHERE id = $4",
            )
            .bind(&prev_hash)
            .bind(&hash)
            .bind(CHAIN_VERSION)
            .bind(row.id)
            .execute(&mut *tx)
            .await?;
            prev_hash = hash;
            rewritten += 1;
        }
    }
    sqlx::query("ALTER TABLE audit ENABLE TRIGGER audit_append_only")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(rewritten)
}

/// Claims the export of `org`'s `day` for this replica.
///
/// Takes a transaction-scoped advisory lock on (org, day), held until the
/// caller's transaction ends, and returns `false` when another replica has
/// already recorded the day with [`record_export`]. A second replica blocks
/// here until the first commits, then sees its row and skips, so exactly one
/// replica exports each day; a failed export rolls back and leaves the day
/// claimable.
pub async fn claim_export(conn: &mut PgConnection, org: &OrgName, day: NaiveDate) -> Result<bool> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("audit-export:{org}:{day}"))
        .execute(&mut *conn)
        .await?;
    let exported: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM audit_exports WHERE org_id = $1 AND day = $2)",
    )
    .bind(org.as_str())
    .bind(day)
    .fetch_one(&mut *conn)
    .await?;
    Ok(!exported)
}

/// Records that `org`'s `day` was exported with `records` records, inside the
/// transaction that holds the [`claim_export`] lock.
pub async fn record_export(
    conn: &mut PgConnection,
    org: &OrgName,
    day: NaiveDate,
    records: usize,
) -> Result<()> {
    sqlx::query("INSERT INTO audit_exports (org_id, day, records) VALUES ($1, $2, $3)")
        .bind(org.as_str())
        .bind(day)
        .bind(i64::try_from(records).unwrap_or(i64::MAX))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// The hashable view of a stored row (Q6).
fn row_shape_of(row: &AuditRow) -> Value {
    json!({
        "org": row.org,
        "ts": row.ts,
        "principal": row.principal,
        "act": row.act,
        "action": row.action,
        "resource": row.resource,
        "decision": row.decision,
        "policy_ids": row.policy_ids,
        "request_id": row.request_id,
        "detail": row.detail,
    })
}

/// `sha256(prev_hash_hex || canonical_json)` rendered as lowercase hex (Q6).
fn chain_hash(prev_hash: &str, canonical: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.as_bytes());
    hasher.update(canonical.as_bytes());
    hex::encode(hasher.finalize())
}

/// Renders a record as canonical JSON (RFC 8785 style): no whitespace and
/// object keys sorted recursively by UTF-16 code unit, so the same record
/// hashes to the same value whatever order its maps were built or stored in.
/// jsonb reorders object keys, and `serde_json`'s `preserve_order` (enabled
/// through cedar-policy-core) keeps whichever order a map arrived in.
fn canonical_record(record: &Value) -> String {
    let mut out = Vec::with_capacity(512);
    write_canonical(record, &mut out);
    String::from_utf8(out).expect("serde_json writes UTF-8")
}

/// Appends the canonical form of `value` to `out`.
fn write_canonical(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push(b'{');
            for (position, (key, item)) in entries.into_iter().enumerate() {
                if position > 0 {
                    out.push(b',');
                }
                write_json(key, out);
                out.push(b':');
                write_canonical(item, out);
            }
            out.push(b'}');
        }
        Value::Array(items) => {
            out.push(b'[');
            for (position, item) in items.iter().enumerate() {
                if position > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        scalar => write_json(scalar, out),
    }
}

/// Appends `value` as compact JSON; strings and numbers use `serde_json`'s
/// escaping and number formatting.
fn write_json<T: serde::Serialize + ?Sized>(value: &T, out: &mut Vec<u8>) {
    serde_json::to_writer(out, value).expect("a JSON scalar always serializes into memory");
}

/// The record as it enters the hash: the row without `id`, `prev_hash` and
/// `hash` (Q6).
fn row_shape(rec: &AuditRecord, ts: DateTime<Utc>, detail: &Value) -> Value {
    json!({
        "org": rec.org.to_string(),
        "ts": ts,
        "principal": rec.principal,
        "act": rec.act,
        "action": rec.action,
        "resource": rec.resource,
        "decision": rec.decision.as_str(),
        "policy_ids": rec.policy_ids,
        "request_id": rec.request_id,
        "detail": detail,
    })
}

impl From<ChainBreak> for StoreError {
    fn from(error: ChainBreak) -> Self {
        StoreError::InvalidValue {
            entity: "audit chain",
            value: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds an object with keys in exactly the given order. Under
    /// `preserve_order` (the dev-dependency enables it, as the server build
    /// does) the map keeps that order; without it the order is sorted anyway.
    fn object(entries: &[(&str, Value)]) -> Value {
        let mut map = serde_json::Map::new();
        for (key, value) in entries {
            map.insert((*key).to_owned(), value.clone());
        }
        Value::Object(map)
    }

    #[test]
    fn canonical_json_sorts_keys_recursively() {
        let inner = object(&[("z", json!(1)), ("y", json!("é"))]);
        let value = object(&[
            ("b", json!([inner])),
            ("a", object(&[("d", Value::Null), ("c", json!(1.5))])),
        ]);
        assert_eq!(
            canonical_record(&value),
            r#"{"a":{"c":1.5,"d":null},"b":[{"y":"é","z":1}]}"#
        );
    }

    #[test]
    fn canonical_json_ignores_insertion_order() {
        let one = object(&[("revision", json!("r-1")), ("run", json!("01M4"))]);
        let other = object(&[("run", json!("01M4")), ("revision", json!("r-1"))]);
        assert_eq!(canonical_record(&one), canonical_record(&other));
    }

    #[test]
    fn canonical_json_orders_keys_by_utf16_code_unit() {
        // U+1F600 encodes as the surrogate pair 0xD83D 0xDE00, below U+FF61,
        // so UTF-16 order puts it first where code point order would not.
        let value = object(&[("\u{FF61}", json!(2)), ("\u{1F600}", json!(1))]);
        assert_eq!(canonical_record(&value), "{\"\u{1F600}\":1,\"\u{FF61}\":2}");
    }
}
