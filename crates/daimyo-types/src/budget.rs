//! Shared budget resource types, period arithmetic, accounting bindings, and
//! micro-USD decimal conversions (§8.3–8.5, `00-read-first.md` §0.2 item 9).

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};

use crate::ids::OrgName;

/// One million micro-USD = $1.00 USD.
pub const MICROUSD_PER_USD: i64 = 1_000_000;

/// Maximum allowed byte length for an opaque accounting label or operation.
pub const MAX_ACCOUNTING_TAG_BYTES: usize = 200;

/// Maximum allowed length for a caller-chosen budget identifier.
pub const MAX_BUDGET_ID_LEN: usize = 128;

/// Budget renewal period (§8.4).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetPeriod {
    /// Non-renewing lifetime budget (default for finite workloads).
    #[default]
    Lifetime,
    /// Calendar week: Monday 00:00 UTC inclusive to next Monday 00:00 UTC exclusive.
    UtcWeek,
    /// Calendar month: 1st 00:00 UTC inclusive to 1st of next month 00:00 UTC exclusive.
    UtcMonth,
}

impl BudgetPeriod {
    /// Stable wire/database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Lifetime => "lifetime",
            Self::UtcWeek => "utc_week",
            Self::UtcMonth => "utc_month",
        }
    }

    /// Parses a wire/database period string.
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "lifetime" => Ok(Self::Lifetime),
            "utc_week" => Ok(Self::UtcWeek),
            "utc_month" => Ok(Self::UtcMonth),
            other => Err(format!(
                "invalid budget period {other:?}; expected one of: lifetime, utc_week, utc_month"
            )),
        }
    }

    /// Returns `(period_start, period_end)` for `at` under this period kind.
    ///
    /// - `Lifetime` returns `(None, None)`.
    /// - `UtcWeek` returns `(Monday 00:00 UTC, next Monday 00:00 UTC)`.
    /// - `UtcMonth` returns `(1st 00:00 UTC, 1st of next month 00:00 UTC)`.
    pub fn bounds(self, at: DateTime<Utc>) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
        match self {
            Self::Lifetime => (None, None),
            Self::UtcWeek => {
                let days_since_monday = i64::from(at.weekday().num_days_from_monday());
                let date = at.date_naive() - Duration::days(days_since_monday);
                let start = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).expect("valid hms"));
                let end = start + Duration::days(7);
                (Some(start), Some(end))
            }
            Self::UtcMonth => {
                let start = Utc
                    .with_ymd_and_hms(at.year(), at.month(), 1, 0, 0, 0)
                    .single()
                    .expect("valid month start");
                let (next_year, next_month) = if at.month() == 12 {
                    (at.year() + 1, 1)
                } else {
                    (at.year(), at.month() + 1)
                };
                let end = Utc
                    .with_ymd_and_hms(next_year, next_month, 1, 0, 0, 0)
                    .single()
                    .expect("valid next month start");
                (Some(start), Some(end))
            }
        }
    }

    /// Period marker embedded in LiteLLM shared user ids (`lifetime` or `YYYY-MM-DD`).
    pub fn user_marker(self, period_start: Option<DateTime<Utc>>) -> String {
        match (self, period_start) {
            (Self::Lifetime, _) => "lifetime".to_owned(),
            (_, Some(start)) => start.format("%Y-%m-%d").to_string(),
            (_, None) => "unbounded".to_owned(),
        }
    }
}

impl fmt::Display for BudgetPeriod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Stable LiteLLM shared-user identifier for `(org, budget_id, period_start)`.
pub fn litellm_user_id(
    org: &str,
    budget_id: &str,
    period: BudgetPeriod,
    period_start: Option<DateTime<Utc>>,
) -> String {
    let marker = period.user_marker(period_start);
    format!("daimyo-budget:{org}:{budget_id}:{marker}")
}

/// Validates a budget identifier: 1..=128 ASCII chars in `[A-Za-z0-9._:-]`.
pub fn validate_budget_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > MAX_BUDGET_ID_LEN {
        return Err(format!(
            "budget id must be 1..={MAX_BUDGET_ID_LEN} characters"
        ));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err("budget id may contain only ASCII letters, digits, '-', '_', '.', ':'".into());
    }
    Ok(())
}

/// Validates an opaque accounting tag (`label` or `operation`): 1..=200 visible ASCII bytes.
pub fn validate_accounting_tag(field: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > MAX_ACCOUNTING_TAG_BYTES {
        return Err(format!(
            "accounting.{field} must be 1..={MAX_ACCOUNTING_TAG_BYTES} bytes"
        ));
    }
    if !value.bytes().all(|b| (0x21..=0x7E).contains(&b)) {
        return Err(format!(
            "accounting.{field} must contain only visible ASCII bytes"
        ));
    }
    Ok(())
}

/// Accounting binding carried on task, session, turn, swarm, and command-task
/// admission requests (§8.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountingBinding {
    /// Budget id within the payer org (defaults to execution org).
    pub budget_id: String,
    /// Optional payer org for shared cross-org pools; defaults to execution org.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_org: Option<OrgName>,
    /// Opaque attribution label (e.g. `c2/installation/intent/42`), max 200 visible ASCII bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Opaque per-dispatch operation identifier, max 200 visible ASCII bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
}

impl AccountingBinding {
    /// Validates all fields of the accounting binding.
    pub fn validate(&self) -> Result<(), String> {
        validate_budget_id(&self.budget_id)?;
        if let Some(label) = &self.label {
            validate_accounting_tag("label", label)?;
        }
        if let Some(op) = &self.operation {
            validate_accounting_tag("operation", op)?;
        }
        Ok(())
    }
}

/// Converts a non-negative USD [`Decimal`] reading to micro-USD, rounding once
/// to the nearest millionth with ties to even (§8.4).
pub fn usd_decimal_to_microusd(usd: Decimal) -> Result<i64, String> {
    if usd.is_sign_negative() {
        return Err(format!("USD amount must be non-negative, got {usd}"));
    }
    let scaled = usd
        .checked_mul(Decimal::from(MICROUSD_PER_USD))
        .ok_or_else(|| format!("USD amount {usd} overflows micro-USD"))?;
    let rounded = scaled.round_dp_with_strategy(0, RoundingStrategy::MidpointNearestEven);
    rounded
        .to_i64()
        .ok_or_else(|| format!("micro-USD amount {rounded} overflows i64"))
}

/// Parses a JSON number or decimal string representing USD into micro-USD,
/// rounding once to nearest millionth with ties to even (§8.4).
pub fn parse_usd_json_to_microusd(value: &serde_json::Value) -> Result<i64, String> {
    match value {
        serde_json::Value::Number(n) => {
            let s = n.to_string();
            let dec = Decimal::from_str(&s)
                .or_else(|_| {
                    // Fallback for scientific notation (e.g. `1e-7`) via scientific parser.
                    Decimal::from_scientific(&s)
                })
                .map_err(|err| format!("invalid decimal number {s:?}: {err}"))?;
            usd_decimal_to_microusd(dec)
        }
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            let dec = Decimal::from_str(trimmed)
                .or_else(|_| Decimal::from_scientific(trimmed))
                .map_err(|err| format!("invalid decimal string {trimmed:?}: {err}"))?;
            usd_decimal_to_microusd(dec)
        }
        other => Err(format!(
            "expected USD decimal number or string, got {other}"
        )),
    }
}

/// Converts a finite non-negative `f64` USD amount into micro-USD via `Decimal`,
/// rounding once to nearest millionth with ties to even.
pub fn usd_f64_to_microusd(usd: f64) -> Result<i64, String> {
    if !usd.is_finite() || usd < 0.0 {
        return Err(format!(
            "USD amount must be finite and non-negative, got {usd}"
        ));
    }
    let dec = Decimal::from_f64(usd)
        .ok_or_else(|| format!("USD amount {usd} cannot be represented as Decimal"))?;
    usd_decimal_to_microusd(dec)
}

/// Converts micro-USD to exact USD [`Decimal`].
pub fn microusd_to_usd_decimal(microusd: i64) -> Decimal {
    Decimal::new(microusd, 6)
}

/// Converts micro-USD to `f64` USD for legacy float boundaries.
pub fn microusd_to_usd_f64(microusd: i64) -> f64 {
    microusd as f64 / MICROUSD_PER_USD as f64
}

/// Parses a non-negative integer decimal string (e.g. `"3000000"`) into micro-USD.
pub fn parse_microusd_str(raw: &str) -> Result<i64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "micro-USD value must be a non-negative decimal integer string, got {raw:?}"
        ));
    }
    trimmed
        .parse::<i64>()
        .map_err(|err| format!("invalid micro-USD integer {raw:?}: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn utc_week_starts_on_monday_midnight() {
        // 2026-12-13 is a Sunday.
        let sun = Utc.with_ymd_and_hms(2026, 12, 13, 15, 30, 0).unwrap();
        let (start, end) = BudgetPeriod::UtcWeek.bounds(sun);
        assert_eq!(
            start,
            Some(Utc.with_ymd_and_hms(2026, 12, 7, 0, 0, 0).unwrap())
        );
        assert_eq!(
            end,
            Some(Utc.with_ymd_and_hms(2026, 12, 14, 0, 0, 0).unwrap())
        );
    }

    #[test]
    fn utc_month_handles_december_rollover() {
        let dec = Utc.with_ymd_and_hms(2026, 12, 13, 15, 30, 0).unwrap();
        let (start, end) = BudgetPeriod::UtcMonth.bounds(dec);
        assert_eq!(
            start,
            Some(Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap())
        );
        assert_eq!(
            end,
            Some(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap())
        );
    }

    #[test]
    fn decimal_conversion_rounds_ties_to_even() {
        // 0.0000005 -> 0 (even), 0.0000015 -> 2 (even), 0.0000025 -> 2 (even).
        assert_eq!(
            usd_decimal_to_microusd(Decimal::from_str("0.0000005").unwrap()).unwrap(),
            0
        );
        assert_eq!(
            usd_decimal_to_microusd(Decimal::from_str("0.0000015").unwrap()).unwrap(),
            2
        );
        assert_eq!(
            usd_decimal_to_microusd(Decimal::from_str("0.0000025").unwrap()).unwrap(),
            2
        );
        assert_eq!(
            parse_usd_json_to_microusd(&serde_json::json!(1.2345675)).unwrap(),
            1_234_568
        );
        assert_eq!(
            parse_usd_json_to_microusd(&serde_json::json!(1e-6)).unwrap(),
            1
        );
    }
}
