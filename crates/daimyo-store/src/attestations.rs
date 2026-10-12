//! Queries over the `attestations` table (M5, F3).
//!
//! One row records that the conformance kit checked an agent image: the image
//! digest it ran, the contract it checked, whether every check passed
//! (`pass`/`fail`), the kit version that ran, and the full report. The
//! controller gates `Ready` on a passing row for (image digest, contract) that
//! is not revoked. A row records its `source`: `kit` when the post carried a
//! full kit report, `manual` otherwise. A revoked row keeps its report and
//! records when, by whom and why it was revoked (campaign 2 I-D3).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::{Result, StoreError};

/// The attestation outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttestationResult {
    /// Every check passed.
    Pass,
    /// At least one check failed.
    Fail,
}

impl AttestationResult {
    /// The stored text form.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
        }
    }

    /// Parses the stored text form.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pass" => Some(Self::Pass),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }
}

/// Where an attestation came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttestationSource {
    /// Posted with a full conformance report from the kit.
    Kit,
    /// Posted without a full kit report.
    Manual,
}

impl AttestationSource {
    /// The stored text form.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Kit => "kit",
            Self::Manual => "manual",
        }
    }

    /// Parses the stored text form.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "kit" => Some(Self::Kit),
            "manual" => Some(Self::Manual),
            _ => None,
        }
    }
}

/// When, by whom and why an attestation was revoked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revocation {
    /// When the revocation was recorded.
    pub at: DateTime<Utc>,
    /// The `sub` of the principal that revoked the attestation.
    pub by: String,
    /// The reason the revoker gave.
    pub reason: String,
}

/// One recorded attestation.
#[derive(Clone, Debug, PartialEq)]
pub struct AttestationRow {
    /// Row id, a 26-character ULID.
    pub id: String,
    /// The image digest the kit ran (the `@sha256:…` suffix of the image).
    pub image_digest: String,
    /// The contract the kit checked, e.g. `v1`.
    pub contract: String,
    /// Whether every check passed.
    pub result: AttestationResult,
    /// The kit version that ran.
    pub kit_version: String,
    /// The `sub` of the principal that posted the report.
    pub principal: String,
    /// The full conformance report.
    pub report: Value,
    /// When the row was recorded.
    pub created_at: DateTime<Utc>,
    /// Whether the report came from the kit or was posted by hand.
    pub source: AttestationSource,
    /// Set once the attestation is revoked; a revoked row never opens the gate.
    pub revocation: Option<Revocation>,
}

/// Records one attestation and returns its id.
#[allow(clippy::too_many_arguments)]
pub async fn insert(
    conn: &mut PgConnection,
    org_id: &str,
    image_digest: &str,
    contract: &str,
    result: AttestationResult,
    kit_version: &str,
    principal: &str,
    report: &Value,
    source: AttestationSource,
) -> Result<String> {
    let id = ulid::Ulid::generate().to_string();
    sqlx::query!(
        r#"
        INSERT INTO attestations (id, org_id, image_digest, contract, result, kit_version, principal, report, source)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        "#,
        id,
        org_id,
        image_digest,
        contract,
        result.as_str(),
        kit_version,
        principal,
        report,
        source.as_str()
    )
    .execute(conn)
    .await?;
    Ok(id)
}

/// True when a passing, unrevoked attestation exists for (image digest,
/// contract).
///
/// The controller's `Ready` gate reads through this: a revision whose image
/// and contract have no such row stays not `Ready`, with reason
/// `AttestationMissing` or, when a passing row was revoked, `AttestationRevoked`
/// (see [`has_revoked_passing`]).
pub async fn has_passing(
    conn: &mut PgConnection,
    org_id: &str,
    image_digest: &str,
    contract: &str,
) -> Result<bool> {
    let found: bool = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1 FROM attestations
            WHERE org_id = $1 AND image_digest = $2 AND contract = $3
              AND result = 'pass' AND revoked_at IS NULL
        )
        "#,
        org_id,
        image_digest,
        contract
    )
    .fetch_one(conn)
    .await?
    .unwrap_or(false);
    Ok(found)
}

/// True when a passing attestation for (image digest, contract) was revoked.
///
/// A revision left without a passing attestation by a revocation reports
/// `AttestationRevoked` rather than `AttestationMissing`.
pub async fn has_revoked_passing(
    conn: &mut PgConnection,
    org_id: &str,
    image_digest: &str,
    contract: &str,
) -> Result<bool> {
    let found: bool = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1 FROM attestations
            WHERE org_id = $1 AND image_digest = $2 AND contract = $3
              AND result = 'pass' AND revoked_at IS NOT NULL
        )
        "#,
        org_id,
        image_digest,
        contract
    )
    .fetch_one(conn)
    .await?
    .unwrap_or(false);
    Ok(found)
}

/// The `NOTIFY` channel announcing that an agent's attestation gate flipped
/// a revision's `Ready` in the store. The controller listens on it to refresh
/// the `Agent` status at once instead of at its next periodic recheck; the
/// API replica that recorded the attestation may not be the one running the
/// controller, so the signal goes through PostgreSQL.
pub const GATE_CHANNEL: &str = "daimyo_attestation_gate";

/// Announces on [`GATE_CHANNEL`] that `agent`'s gate flipped; the payload is
/// `<org>/<agent>`. Delivered when the surrounding transaction commits.
pub async fn notify_gate_changed(conn: &mut PgConnection, org_id: &str, agent: &str) -> Result<()> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(GATE_CHANNEL)
        .bind(format!("{org_id}/{agent}"))
        .execute(conn)
        .await?;
    Ok(())
}

/// A row as the queries below read it; [`Record::into_row`] parses it.
struct Record {
    id: String,
    image_digest: String,
    contract: String,
    result: String,
    kit_version: String,
    principal: String,
    report: Value,
    created_at: DateTime<Utc>,
    source: String,
    revoked_at: Option<DateTime<Utc>>,
    revoked_by: Option<String>,
    revocation_reason: Option<String>,
}

impl Record {
    /// The typed row, or `None` when a stored enum is not one of its values.
    fn into_row(self) -> Option<AttestationRow> {
        let revocation = match (self.revoked_at, self.revoked_by, self.revocation_reason) {
            (Some(at), Some(by), Some(reason)) => Some(Revocation { at, by, reason }),
            _ => None,
        };
        Some(AttestationRow {
            id: self.id,
            image_digest: self.image_digest,
            contract: self.contract,
            result: AttestationResult::parse(&self.result)?,
            kit_version: self.kit_version,
            principal: self.principal,
            report: self.report,
            created_at: self.created_at,
            source: AttestationSource::parse(&self.source)?,
            revocation,
        })
    }
}

/// One page of an org's attestations, newest first, optionally filtered by
/// image digest: up to `limit` rows strictly after the keyset position
/// `after` (`(created_at, id)` of the previous page's last row).
pub async fn list_page(
    conn: &mut PgConnection,
    org_id: &str,
    image_digest: Option<&str>,
    after: Option<(DateTime<Utc>, &str)>,
    limit: i64,
) -> Result<Vec<AttestationRow>> {
    let (after_at, after_id) = after.unzip();
    let rows = sqlx::query_as!(
        Record,
        r#"
        SELECT id, image_digest, contract, result, kit_version, principal, report, created_at,
               source, revoked_at, revoked_by, revocation_reason
        FROM attestations
        WHERE org_id = $1 AND ($2::text IS NULL OR image_digest = $2)
          AND ($3::timestamptz IS NULL OR (created_at, id) < ($3, $4::text))
        ORDER BY created_at DESC, id DESC
        LIMIT $5
        "#,
        org_id,
        image_digest,
        after_at,
        after_id,
        limit
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().filter_map(Record::into_row).collect())
}

/// Reads one attestation of an org.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
) -> Result<Option<AttestationRow>> {
    let row = sqlx::query_as!(
        Record,
        r#"
        SELECT id, image_digest, contract, result, kit_version, principal, report, created_at,
               source, revoked_at, revoked_by, revocation_reason
        FROM attestations
        WHERE org_id = $1 AND id = $2
        "#,
        org_id,
        id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.and_then(Record::into_row))
}

/// What [`revoke`] did.
#[derive(Clone, Debug, PartialEq)]
pub enum RevokeOutcome {
    /// The attestation is now revoked; the row carries the revocation.
    Revoked(AttestationRow),
    /// The attestation was already revoked; nothing changed.
    AlreadyRevoked(AttestationRow),
    /// No attestation of that id belongs to the org.
    NotFound,
}

/// Revokes one attestation of an org: records `by`, `reason` and the time on
/// the row. The row is locked for the rest of the transaction, so a concurrent
/// revoke sees it already revoked.
pub async fn revoke(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    by: &str,
    reason: &str,
) -> Result<RevokeOutcome> {
    let current = sqlx::query_as!(
        Record,
        r#"
        SELECT id, image_digest, contract, result, kit_version, principal, report, created_at,
               source, revoked_at, revoked_by, revocation_reason
        FROM attestations
        WHERE org_id = $1 AND id = $2
        FOR UPDATE
        "#,
        org_id,
        id
    )
    .fetch_optional(&mut *conn)
    .await?;
    let Some(current) = current.and_then(Record::into_row) else {
        return Ok(RevokeOutcome::NotFound);
    };
    if current.revocation.is_some() {
        return Ok(RevokeOutcome::AlreadyRevoked(current));
    }
    let row = sqlx::query_as!(
        Record,
        r#"
        UPDATE attestations
        SET revoked_at = now(), revoked_by = $3, revocation_reason = $4
        WHERE org_id = $1 AND id = $2
        RETURNING id, image_digest, contract, result, kit_version, principal, report, created_at,
                  source, revoked_at, revoked_by, revocation_reason
        "#,
        org_id,
        id,
        by,
        reason
    )
    .fetch_one(conn)
    .await?;
    let Some(row) = row.into_row() else {
        return Err(StoreError::InvalidValue {
            entity: "attestation",
            value: id.to_owned(),
        });
    };
    Ok(RevokeOutcome::Revoked(row))
}
