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

#[test]
fn the_sidecar_image_defaults_to_the_matching_daimyo_sidecar() {
    use clap::Parser;
    let cli = daimyoctl::Cli::try_parse_from([
        "daimyoctl",
        "conformance",
        "--runtime",
        "kubernetes",
        "agent:latest",
    ])
    .expect("the arguments parse");
    let daimyoctl::Command::Conformance { sidecar_image, .. } = cli.command else {
        panic!("conformance parses as the conformance command");
    };
    assert!(
        sidecar_image.starts_with("registry.gitlab.home.shdr.ch/so/daimyo/daimyo-sidecar:"),
        "{sidecar_image}"
    );
    assert_eq!(sidecar_image, daimyo_conformance::default_sidecar_image());
}

#[test]
fn an_empty_sidecar_image_fails_before_any_cluster_call() {
    let options = daimyoctl::conformance::KubeOptions {
        namespace: None,
        runtime_class: None,
        pull_secret: Vec::new(),
        sidecar_image: String::new(),
    };
    let error = options.config().expect_err("an empty image is rejected");
    assert!(
        format!("{error:#}").contains("--sidecar-image"),
        "{error:#}"
    );
    let options = daimyoctl::conformance::KubeOptions {
        namespace: Some("ns".to_owned()),
        runtime_class: None,
        pull_secret: Vec::new(),
        sidecar_image: "registry.example/sidecar:1".to_owned(),
    };
    let cfg = options.config().expect("a named image is valid");
    assert_eq!(cfg.fake_sidecar_image, "registry.example/sidecar:1");
    assert_eq!(cfg.namespace, "ns");
    assert_eq!(cfg.runtime_class, "kata");
}

#[test]
fn a_spec_file_and_sample_input_flags_supply_inputs() {
    let path = std::env::temp_dir().join(format!("conformance-spec-{}.yaml", std::process::id()));
    std::fs::write(
        &path,
        r#"
operations:
  - name: ask
    inputSchema: { type: object, required: [prompt] }
    outputSchema: { type: object }
    sampleInput: { prompt: from-file }
"#,
    )
    .unwrap();
    let spec = daimyoctl::conformance::load_spec(&daimyoctl::conformance::SpecSource {
        agent: Some(path.clone()),
        sample_input: vec![r#"ask={"prompt":"from-flag"}"#.to_owned()],
        cancel_input: vec![r#"ask={"prompt":"wait"}"#.to_owned()],
        call_result: Vec::new(),
    });
    std::fs::remove_file(&path).ok();
    let spec = spec.expect("the spec file loads");
    assert_eq!(
        spec.operations[0].sample_input,
        serde_json::json!({"prompt": "from-flag"})
    );
    assert_eq!(
        spec.cancel_input_for("ask"),
        Some(serde_json::json!({"prompt": "wait"}))
    );
    let bad = daimyoctl::conformance::load_spec(&daimyoctl::conformance::SpecSource {
        sample_input: vec!["say".to_owned()],
        ..Default::default()
    });
    assert!(bad.is_err());
}

#[test]
fn call_result_flags_answer_child_calls_and_need_a_name() {
    let spec = daimyoctl::conformance::load_spec(&daimyoctl::conformance::SpecSource {
        call_result: vec![r#"echo.say={"echo":{"text":"x"}}"#.to_owned()],
        ..Default::default()
    })
    .expect("the built-in spec loads with a call result");
    assert_eq!(
        spec.call_answers()["echo.say"],
        serde_json::json!({"echo": {"text": "x"}})
    );
    for bad in ["echo.say", "echo=1"] {
        let refused = daimyoctl::conformance::load_spec(&daimyoctl::conformance::SpecSource {
            call_result: vec![bad.to_owned()],
            ..Default::default()
        });
        assert!(refused.is_err(), "{bad} is refused");
    }
}

#[test]
fn a_harness_agent_file_supplies_the_rendered_harness_config() {
    let path = std::env::temp_dir().join(format!(
        "conformance-harness-agent-{}.yaml",
        std::process::id()
    ));
    std::fs::write(
        &path,
        r#"
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: design
spec:
  project: ivy
  harness:
    kind: claude-code
    image: registry.example/ivy@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
    model: moira/strong
  grants:
    - name: models
      model: { models: [moira/strong], budgetUsd: 5 }
"#,
    )
    .unwrap();
    let spec = daimyoctl::conformance::load_spec(&daimyoctl::conformance::SpecSource {
        agent: Some(path.clone()),
        ..Default::default()
    });
    std::fs::remove_file(&path).ok();
    let spec = spec.expect("the harness CR loads");
    assert_eq!(spec.config_bundle["harness"]["kind"], "claude-code");
    assert_eq!(spec.config_bundle["harness"]["model"], "moira/strong");
    assert_eq!(spec.operations[0].name.as_str(), "ask");
}
