//! The `daimyoctl conformance` command (§14.4, M5 F4).
//!
//! Runs the agent contract conformance kit (`daimyo_conformance`) against an
//! image and renders the [`Report`]. The exit code is 0 only when every check
//! passed. With `--attest`, the report is posted to the server as an
//! attestation for the org.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use daimyo_conformance::{
    Conformance, ConformanceSpec, DockerRuntime, KubeConformanceConfig, KubernetesRuntime, Report,
    UrlRuntime, spec_from_yaml,
};

use crate::client::Client;
use crate::output::Format;

/// How the kit starts the agent image.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum ConformanceRuntime {
    /// Run the image with the local Docker daemon.
    Docker,
    /// Run the image as a pod beside `daimyo-sidecar conformance`; the kit
    /// dials the pod IP in-cluster and port-forwards otherwise.
    Kubernetes,
    /// Check an already-running agent over HTTP.
    Url,
}

/// Where the conformance spec comes from: `--agent` plus input overrides.
#[derive(Clone, Debug, Default)]
pub struct SpecSource {
    /// A conformance spec file or an Agent CR (`--agent`).
    pub agent: Option<PathBuf>,
    /// `--sample-input <operation>=<json>` overrides.
    pub sample_input: Vec<String>,
    /// `--cancel-input <operation>=<json>` overrides.
    pub cancel_input: Vec<String>,
    /// `--call-result <agent.operation>=<json>` answers, for the agent's child calls.
    pub call_result: Vec<String>,
}

/// Placement of the conformance pod under `--runtime kubernetes`.
#[derive(Clone, Debug)]
pub struct KubeOptions {
    /// `--namespace`.
    pub namespace: Option<String>,
    /// `--runtime-class`.
    pub runtime_class: Option<String>,
    /// `--pull-secret`, repeatable.
    pub pull_secret: Vec<String>,
    /// `--sidecar-image`.
    pub sidecar_image: String,
}

impl KubeOptions {
    /// The kit config these options describe, validated so a missing
    /// sidecar image fails before any cluster call.
    pub fn config(self) -> Result<KubeConformanceConfig> {
        let defaults = KubeConformanceConfig::default();
        let cfg = KubeConformanceConfig {
            namespace: self.namespace.unwrap_or(defaults.namespace.clone()),
            runtime_class: self.runtime_class.unwrap_or(defaults.runtime_class.clone()),
            image_pull_secrets: self.pull_secret,
            fake_sidecar_image: self.sidecar_image,
            ..defaults
        };
        cfg.validate()?;
        Ok(cfg)
    }
}

/// Runs `daimyoctl conformance <image>`.
#[allow(clippy::too_many_arguments)]
pub async fn conformance(
    client: &Client,
    image: &str,
    source: SpecSource,
    runtime: ConformanceRuntime,
    url: Option<String>,
    kube: KubeOptions,
    format: Format,
    attest: bool,
    server: &str,
    org: Option<String>,
) -> Result<ExitCode> {
    let spec = load_spec(&source)?;
    // The agent resources (the CR's, else the task-pod defaults) size the
    // kubernetes pod: the agent container's requests/limits and its writable
    // /workspace emptyDir.
    let resources = spec.resources.clone();
    let conformance = Conformance::new(spec);
    let report = match runtime {
        ConformanceRuntime::Docker => {
            let runtime = DockerRuntime::new();
            conformance.run(&runtime, image).await
        }
        ConformanceRuntime::Kubernetes => {
            let cfg = KubeConformanceConfig {
                resources,
                ..kube.config()?
            };
            let kube = kube::Client::try_default()
                .await
                .context("no kubernetes cluster is reachable for the kubernetes runtime")?;
            let runtime = KubernetesRuntime::new(kube, cfg);
            conformance.run(&runtime, image).await
        }
        ConformanceRuntime::Url => {
            let base = url_to_url(url.as_deref())?;
            let runtime = UrlRuntime::new(base);
            conformance.run(&runtime, image).await
        }
    };
    render(&report, format);
    if attest {
        let org = org.ok_or_else(|| anyhow::anyhow!("--org is required with --attest"))?;
        post_attestation(client, server, &org, image, &report).await?;
    }
    Ok(report_exit_code(&report))
}

/// The process exit code for a conformance [`Report`]: success only when
/// every check passed.
pub fn report_exit_code(report: &daimyo_conformance::Report) -> ExitCode {
    if report.passed() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

/// Loads the conformance spec: a spec file or Agent CR (`--agent`), else the
/// operations the echo agents share, then applies `--sample-input`,
/// `--cancel-input` and `--call-result`.
pub fn load_spec(source: &SpecSource) -> Result<ConformanceSpec> {
    let mut spec = match &source.agent {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("the agent file {} could not be read", path.display()))?;
            spec_from_yaml(&text).map_err(|error| {
                anyhow::anyhow!("the agent file is not a conformance spec: {error}")
            })?
        }
        None => ConformanceSpec::from_yaml_str(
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
        .map_err(|error| anyhow::anyhow!("the built-in spec does not parse: {error}"))?,
    };
    for (flag, values, sample) in [
        ("--sample-input", &source.sample_input, true),
        ("--cancel-input", &source.cancel_input, false),
    ] {
        for value in values {
            let (operation, json) = value
                .split_once('=')
                .with_context(|| format!("{flag} {value:?} is not <operation>=<json>"))?;
            let input: serde_json::Value = serde_json::from_str(json)
                .with_context(|| format!("{flag} for {operation} is not JSON"))?;
            spec.set_input(operation, input, sample)
                .map_err(|error| anyhow::anyhow!("{flag}: {error}"))?;
        }
    }
    for value in &source.call_result {
        let (callee, json) = value.split_once('=').with_context(|| {
            format!("--call-result {value:?} is not <agent>.<operation>=<json>")
        })?;
        let result: serde_json::Value = serde_json::from_str(json)
            .with_context(|| format!("--call-result for {callee} is not JSON"))?;
        spec.set_call_result(callee, result)
            .map_err(|error| anyhow::anyhow!("--call-result: {error}"))?;
    }
    Ok(spec)
}

/// The `--url` of the `url` runtime as a URL.
fn url_to_url(url: Option<&str>) -> Result<url::Url> {
    let Some(raw) = url else {
        bail!("--url is required with --runtime url");
    };
    url::Url::parse(raw).with_context(|| format!("--url {raw:?} is not a URL"))
}

/// Prints the report as `format` dictates.
fn render(report: &Report, format: Format) {
    match format {
        Format::Json => println!("{}", report.to_json()),
        Format::Table => println!("{}", report.to_human()),
    }
}

/// Posts the report as an attestation for `org`.
///
/// The image digest is the `@sha256:…` suffix of the image; images that are
/// not pinned to a digest cannot be attested, because the controller gates on
/// the digest.
async fn post_attestation(
    client: &Client,
    server: &str,
    org: &str,
    image: &str,
    report: &Report,
) -> Result<()> {
    let Some((_, digest)) = image.rsplit_once("@sha256:") else {
        bail!("--attest needs an image pinned to a digest, got {image:?}");
    };
    let image_digest = format!("sha256:{digest}");
    let body = serde_json::json!({
        "imageDigest": image_digest,
        "contract": report.contract,
        "result": if report.passed() { "pass" } else { "fail" },
        "kitVersion": report.kit_version,
        "report": serde_json::to_value(report).unwrap_or(serde_json::Value::Null),
    });
    let _: serde_json::Value = client
        .post(&format!("/v1/orgs/{org}/attestations"), Some(&body))
        .await
        .with_context(|| format!("the attestation could not be posted to {server}"))?;
    eprintln!("attested {image_digest} for org {org}");
    Ok(())
}
