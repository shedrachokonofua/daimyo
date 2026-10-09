//! CLI exit codes for `daimyoctl conformance --runtime url` (§14.4, M5 F4).
//!
//! The passing case runs against the in-process echo agent; the failing case
//! against the deliberately broken agent. Both run the same
//! `Conformance::run` the CLI invokes and assert on the exit code the CLI's
//! own [`report_exit_code`] mapping returns.

use daimyo_a2a::testing::EchoAgent;
use daimyo_conformance::{BrokenAgent, Conformance, ConformanceSpec, Timeouts, UrlRuntime};
use daimyoctl::conformance::report_exit_code;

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

#[tokio::test]
async fn conformance_exits_zero_for_the_echo_agent() {
    let echo = EchoAgent::start().await.unwrap();
    let runtime = UrlRuntime::new(echo.url().clone());
    let report = Conformance::new(echo_spec())
        .with_timeouts(Timeouts::for_tests())
        .run(&runtime, "echo:latest")
        .await;
    assert!(report.passed(), "the echo agent must pass");
    assert_eq!(report_exit_code(&report), std::process::ExitCode::SUCCESS);
}

#[tokio::test]
async fn conformance_exits_nonzero_for_the_broken_agent() {
    let broken = BrokenAgent::start().await.unwrap();
    let runtime = UrlRuntime::new(broken.url().clone());
    let report = Conformance::new(echo_spec())
        .with_timeouts(Timeouts::for_tests())
        .run(&runtime, "broken:latest")
        .await;
    assert!(!report.passed(), "the broken agent must fail");
    assert_ne!(report_exit_code(&report), std::process::ExitCode::SUCCESS);
}
