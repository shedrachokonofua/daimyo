//! Queries over the `attestations` table (M5, F3).
//!
//! One row records that the conformance kit checked an agent image: the image
//! digest it ran, the contract it checked, whether every check passed
//! (`pass`/`fail`), the kit version that ran, and the full report. The
//! controller gates `Ready` on a passing row for (image digest, contract).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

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
) -> Result<String> {
    let id = ulid::Ulid::generate().to_string();
    sqlx::query!(
        r#"
        INSERT INTO attestations (id, org_id, image_digest, contract, result, kit_version, principal, report)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        "#,
        id,
        org_id,
        image_digest,
        contract,
        result.as_str(),
        kit_version,
        principal,
        report
    )
    .execute(conn)
    .await?;
    Ok(id)
}
/// True when a passing attestation exists for (image digest, contract).
///
/// The controller's `Ready` gate reads through this: a revision whose image
/// and contract have no passing row stays not `Ready` with reason
/// `AttestationMissing`.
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
            WHERE org_id = $1 AND image_digest = $2 AND contract = $3 AND result = 'pass'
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

/// Lists attestations of an org, newest first, optionally filtered by image digest.
pub async fn list(
    conn: &mut PgConnection,
    org_id: &str,
    image_digest: Option<&str>,
) -> Result<Vec<AttestationRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, image_digest, contract, result, kit_version, principal, report, created_at
        FROM attestations
        WHERE org_id = $1 AND ($2::text IS NULL OR image_digest = $2)
        ORDER BY created_at DESC, id DESC
        "#,
        org_id,
        image_digest
    )
    .fetch_all(conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(result) = AttestationResult::parse(&row.result) else {
            continue;
        };
        out.push(AttestationRow {
            id: row.id,
            image_digest: row.image_digest,
            contract: row.contract,
            result,
            kit_version: row.kit_version,
            principal: row.principal,
            report: row.report,
            created_at: row.created_at,
        });
    }
    Ok(out)
}
