//! The conformance report: one result per §13.7 check.

use serde::{Deserialize, Serialize};

/// Outcome of one conformance check.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    /// The agent satisfied the check.
    Pass,
    /// The agent violated the check.
    Fail,
    /// The check did not apply (e.g. a secret scan without exec access).
    Skip,
}

/// The outcome of one named check; `detail` never carries a canary token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    /// Check name, e.g. `readiness`, `stream:say` or `secrets-env`.
    pub name: String,
    /// The outcome.
    pub status: CheckStatus,
    /// What was observed.
    pub detail: String,
}

impl CheckResult {
    /// A passing check named `name`.
    pub fn pass(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Pass,
            detail: detail.into(),
        }
    }

    /// A failing check named `name`.
    pub fn fail(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Fail,
            detail: detail.into(),
        }
    }

    /// A check that did not apply.
    pub fn skip(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Skip,
            detail: detail.into(),
        }
    }
}

/// The outcome of one `daimyoctl conformance` run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Report {
    /// One result per check, in run order.
    pub checks: Vec<CheckResult>,
    /// The conformance kit version.
    pub kit_version: String,
    /// The agent contract version the kit checked (`"v1"`).
    pub contract: String,
}

impl Report {
    /// True when no check failed; skips are tolerated.
    pub fn passed(&self) -> bool {
        self.checks
            .iter()
            .all(|check| check.status != CheckStatus::Fail)
    }

    /// How many checks failed.
    pub fn failed(&self) -> usize {
        self.checks
            .iter()
            .filter(|check| check.status == CheckStatus::Fail)
            .count()
    }

    /// How many checks were skipped.
    pub fn skipped(&self) -> usize {
        self.checks
            .iter()
            .filter(|check| check.status == CheckStatus::Skip)
            .count()
    }

    /// Pretty JSON rendering for machine consumers.
    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).expect("a report serializes")
    }

    /// Human rendering: one line per check plus a summary.
    pub fn to_human(&self) -> String {
        let mut lines = vec![format!(
            "daimyo conformance — contract {}, kit {}",
            self.contract, self.kit_version
        )];
        for check in &self.checks {
            let verdict = match check.status {
                CheckStatus::Pass => "PASS",
                CheckStatus::Fail => "FAIL",
                CheckStatus::Skip => "SKIP",
            };
            if check.detail.is_empty() {
                lines.push(format!("{verdict} {}", check.name));
            } else {
                lines.push(format!("{verdict} {}: {}", check.name, check.detail));
            }
        }
        let passed = self.checks.len() - self.failed() - self.skipped();
        lines.push(format!(
            "{} passed, {} failed, {} skipped",
            passed,
            self.failed(),
            self.skipped()
        ));
        lines.join("\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report() -> Report {
        Report {
            checks: vec![
                CheckResult::pass("readiness", "ready after 1s"),
                CheckResult::fail("cancel", "no canceled terminal"),
                CheckResult::skip("secrets-env", "no exec access"),
            ],
            kit_version: "0.1.0".to_owned(),
            contract: "v1".to_owned(),
        }
    }

    #[test]
    fn a_failing_check_fails_the_report() {
        let report = report();
        assert!(!report.passed());
        assert_eq!(report.failed(), 1);
        assert_eq!(report.skipped(), 1);
    }

    #[test]
    fn skips_alone_still_pass() {
        let mut report = report();
        report
            .checks
            .retain(|check| check.status != CheckStatus::Fail);
        assert!(report.passed());
    }

    #[test]
    fn statuses_serialize_as_pass_fail_skip() {
        let json = serde_json::to_value(report()).unwrap();
        let statuses: Vec<&str> = json["checks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|check| check["status"].as_str().unwrap())
            .collect();
        assert_eq!(statuses, ["pass", "fail", "skip"]);
        assert_eq!(json["contract"], "v1");
        let back: Report = serde_json::from_value(json).unwrap();
        assert_eq!(back, report());
    }

    #[test]
    fn the_human_rendering_names_each_check_and_the_summary() {
        let human = report().to_human();
        assert!(human.contains("PASS readiness: ready after 1s"));
        assert!(human.contains("FAIL cancel: no canceled terminal"));
        assert!(human.contains("SKIP secrets-env: no exec access"));
        assert!(human.contains("1 passed, 1 failed, 1 skipped"));
    }
}
