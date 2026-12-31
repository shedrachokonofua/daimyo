//! Why a runner lost a run that was still working.

use chrono::{DateTime, SubsecRound, Utc};
use serde::{Deserialize, Serialize};

/// Status metadata key of the `canceled` final a runner sends when it cuts a
/// run. A `canceled` final without it is not a cut.
pub const RUNNER_CUT_METADATA_KEY: &str = "daimyo.io/runnerCut";

/// What interrupted a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InterruptionCause {
    /// The runner was draining and the drain timeout passed.
    DrainTimeout,
    /// The run used more disk than the runner allows.
    DiskCap,
    /// The run is confirmed gone and its runner never reported why.
    RunnerUnreachable,
}

impl InterruptionCause {
    /// The wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DrainTimeout => "drain_timeout",
            Self::DiskCap => "disk_cap",
            Self::RunnerUnreachable => "runner_unreachable",
        }
    }
}

/// An interrupted run: when, why and on which runner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interruption {
    /// When the runner cut the run, or the loss was confirmed.
    pub at: DateTime<Utc>,
    /// Why.
    pub cause: InterruptionCause,
    /// The runner's name.
    pub runner: String,
}

impl Interruption {
    /// An interruption at `at`, kept to whole seconds.
    pub fn new(cause: InterruptionCause, runner: impl Into<String>, at: DateTime<Utc>) -> Self {
        Self {
            at: at.trunc_subsecs(0),
            cause,
            runner: runner.into(),
        }
    }

    /// `at` in its wire spelling.
    pub fn at_rfc3339(&self) -> String {
        self.at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    /// The failure message of a turn this interruption lost.
    pub fn message(&self) -> String {
        let Self { cause, runner, .. } = self;
        let at = self.at_rfc3339();
        match cause {
            InterruptionCause::RunnerUnreachable => {
                format!("runner unreachable (runner {runner}, {at})")
            }
            cause => format!("runner cut: {} (runner {runner}, {at})", cause.as_str()),
        }
    }
}

/// The report a runner sends before it removes a busy run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerCut {
    /// The cut itself.
    #[serde(flatten)]
    pub interruption: Interruption,
    /// False when the journal sync did not finish in its time.
    pub journal_synced: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_report_and_its_messages_keep_the_contract_spelling() {
        let at = "2026-12-23T16:58:11.700Z".parse().expect("time");
        let report = RunnerCut {
            interruption: Interruption::new(
                InterruptionCause::DrainTimeout,
                "daimyo-molecule-1",
                at,
            ),
            journal_synced: true,
        };
        let wire = serde_json::json!({
            "at": "2026-12-23T16:58:11Z",
            "cause": "drain_timeout",
            "runner": "daimyo-molecule-1",
            "journalSynced": true,
        });
        assert_eq!(serde_json::to_value(&report).expect("json"), wire);
        assert_eq!(
            serde_json::from_value::<RunnerCut>(wire).expect("parse"),
            report
        );
        assert_eq!(
            report.interruption.message(),
            "runner cut: drain_timeout (runner daimyo-molecule-1, 2026-12-23T16:58:11Z)"
        );
        let lost = Interruption::new(
            InterruptionCause::RunnerUnreachable,
            "daimyo-molecule-1",
            at,
        );
        assert_eq!(
            lost.message(),
            "runner unreachable (runner daimyo-molecule-1, 2026-12-23T16:58:11Z)"
        );
    }
}
