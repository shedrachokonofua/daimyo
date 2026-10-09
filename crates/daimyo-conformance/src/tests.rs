//! The full suite against the in-process echo agent (all HTTP checks pass)
//! and the deliberately broken agent (the specific failures are named).

mod broken;

use std::collections::BTreeMap;

use daimyo_a2a::testing::EchoAgent;

use crate::report::CheckStatus;
use crate::run::{Conformance, Timeouts};
use crate::runtime::UrlRuntime;
use crate::spec::ConformanceSpec;

use self::broken::BrokenAgent;

/// The spec the echo suites check against.
fn echo_spec() -> ConformanceSpec {
    ConformanceSpec::from_yaml_str(
        r#"
operations:
  - name: say
    inputSchema: { type: object }
    outputSchema: { type: object }
    sampleInput: { text: hello }
    cancelInput: { sleepMs: 30000 }
configBundle: {}
"#,
    )
    .unwrap()
}

/// The spec the broken suites check against.
fn broken_spec() -> ConformanceSpec {
    ConformanceSpec::from_yaml_str(
        r#"
operations:
  - name: say
    inputSchema: { type: object }
    outputSchema: { type: object }
    sampleInput: { text: hello }
    cancelInput: { sleepMs: 30000 }
configBundle: {}
"#,
    )
    .unwrap()
}

/// Check outcomes by name.
fn outcomes(report: &crate::report::Report) -> BTreeMap<String, CheckStatus> {
    report
        .checks
        .iter()
        .map(|check| (check.name.clone(), check.status))
        .collect()
}

/// The detail of one named check.
fn detail(report: &crate::report::Report, name: &str) -> String {
    report
        .checks
        .iter()
        .find(|check| check.name == name)
        .map(|check| check.detail.clone())
        .unwrap_or_default()
}

#[tokio::test]
async fn the_kit_passes_against_the_echo_agent() {
    let echo = EchoAgent::start().await.unwrap();
    let runtime = UrlRuntime::new(echo.url().clone());
    let report = Conformance::new(echo_spec())
        .with_timeouts(Timeouts::for_tests())
        .run(&runtime, "echo:latest")
        .await;
    let names: Vec<&str> = report
        .checks
        .iter()
        .map(|check| check.name.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "readiness",
            "agent-card",
            "stream:say",
            "events",
            "status",
            "cancel",
            "resubscribe",
            "secrets-env",
            "secrets-files",
        ],
        "unexpected check list:\n{}",
        report.to_human()
    );
    assert_eq!(report.contract, "v1");
    assert!(
        report.passed(),
        "the echo agent must pass:\n{}",
        report.to_human()
    );
    let outcomes = outcomes(&report);
    assert_eq!(outcomes["secrets-env"], CheckStatus::Skip);
    assert_eq!(outcomes["secrets-files"], CheckStatus::Skip);
    assert!(
        outcomes
            .iter()
            .filter(|(name, _)| !name.starts_with("secrets-"))
            .all(|(_, status)| *status == CheckStatus::Pass)
    );
}

#[tokio::test]
async fn the_kit_names_the_broken_agents_failures() {
    let broken = BrokenAgent::start().await.unwrap();
    let runtime = UrlRuntime::new(broken.url().clone());
    let report = Conformance::new(broken_spec())
        .with_timeouts(Timeouts::for_tests())
        .run(&runtime, "broken:latest")
        .await;
    assert!(!report.passed(), "the broken agent must fail");
    let failed: Vec<&str> = report
        .checks
        .iter()
        .filter(|check| check.status == CheckStatus::Fail)
        .map(|check| check.name.as_str())
        .collect();
    assert_eq!(failed, ["agent-card", "stream:say", "events", "cancel"]);
    assert!(
        detail(&report, "agent-card").contains("shout"),
        "the card failure must name the wrong skill: {}",
        detail(&report, "agent-card")
    );
    assert!(
        detail(&report, "stream:say").contains("bogus_event"),
        "the stream failure must name the unknown event: {}",
        detail(&report, "stream:say")
    );
    assert!(
        detail(&report, "events").contains("bogus_event"),
        "the vocabulary failure must name the unknown event: {}",
        detail(&report, "events")
    );
    assert!(
        detail(&report, "cancel").contains("no canceled terminal"),
        "the cancel failure must name the missing terminal: {}",
        detail(&report, "cancel")
    );
    assert_eq!(
        outcomes(&report)["status"],
        CheckStatus::Pass,
        "status observed idle→busy; the ignored cancel is cancel's failure"
    );
    assert_eq!(
        outcomes(&report)["resubscribe"],
        CheckStatus::Pass,
        "the broken agent resubscribes correctly"
    );
}
