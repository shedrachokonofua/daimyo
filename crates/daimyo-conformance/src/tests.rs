//! The full suite against the in-process echo agent (all HTTP checks pass)
//! and the deliberately broken agent (the specific failures are named).

use std::collections::BTreeMap;

use daimyo_a2a::testing::EchoAgent;

use crate::report::CheckStatus;
use crate::run::{Conformance, Timeouts};
use crate::runtime::UrlRuntime;
use crate::spec::ConformanceSpec;

use crate::testing::BrokenAgent;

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
        detail(&report, "stream:say").contains("missing field `text`"),
        "the stream failure must name the malformed known event: {}",
        detail(&report, "stream:say")
    );
    assert!(
        detail(&report, "events").contains("missing field `text`"),
        "the vocabulary failure must name the malformed known event: {}",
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

/// Which agent events [`event_filter`] removes from the echo agent's streams.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Strip {
    /// From every stream: an event-less agent, like a `job=True` one.
    Every,
    /// From `tasks/resubscribe` only: a replay that drops seen events.
    Resubscribe,
}

/// A proxy in front of the echo agent that removes its agent events (the
/// non-final status updates carrying data) from the streams `strip` names.
async fn event_filter(upstream: url::Url, strip: Strip) -> url::Url {
    use axum::body::{Body, Bytes};
    use axum::http::{HeaderMap, Method, Uri, header};
    use futures::StreamExt as _;

    let http = reqwest::Client::new();
    let base = upstream.as_str().trim_end_matches('/').to_owned();
    let app = axum::Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let http = http.clone();
            let url = format!(
                "{base}{}",
                uri.path_and_query().map_or("/", |path| path.as_str())
            );
            async move {
                let rpc: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                let filter = match strip {
                    Strip::Every => true,
                    Strip::Resubscribe => rpc["method"] == "tasks/resubscribe",
                };
                let mut request = http.request(method, url).body(body);
                for name in [header::CONTENT_TYPE, header::ACCEPT] {
                    if let Some(value) = headers.get(&name) {
                        request = request.header(name, value);
                    }
                }
                let response = request.send().await.expect("the echo agent answers");
                let status = response.status();
                let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
                let sse = content_type
                    .as_ref()
                    .is_some_and(|value| value.as_bytes().starts_with(b"text/event-stream"));
                let body = if filter && sse {
                    let frames = futures::stream::unfold(
                        (response.bytes_stream(), Vec::<u8>::new()),
                        |(mut upstream, mut buffer)| async move {
                            loop {
                                if let Some(end) =
                                    buffer.windows(2).position(|window| window == b"\n\n")
                                {
                                    let frame: Vec<u8> = buffer.drain(..end + 2).collect();
                                    if is_agent_event(&frame) {
                                        continue;
                                    }
                                    return Some((
                                        Ok::<_, std::io::Error>(Bytes::from(frame)),
                                        (upstream, buffer),
                                    ));
                                }
                                match upstream.next().await {
                                    Some(Ok(chunk)) => buffer.extend_from_slice(&chunk),
                                    _ if buffer.is_empty() => return None,
                                    _ => {
                                        let rest = std::mem::take(&mut buffer);
                                        return Some((Ok(Bytes::from(rest)), (upstream, buffer)));
                                    }
                                }
                            }
                        },
                    );
                    Body::from_stream(frames)
                } else {
                    Body::from_stream(response.bytes_stream())
                };
                let mut reply = axum::response::Response::new(body);
                *reply.status_mut() = status;
                if let Some(value) = content_type {
                    reply.headers_mut().insert(header::CONTENT_TYPE, value);
                }
                reply
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{address}").parse().unwrap()
}

/// Whether one SSE frame is an agent event: a non-final status update whose
/// message carries a data part.
fn is_agent_event(frame: &[u8]) -> bool {
    let text = String::from_utf8_lossy(frame);
    text.lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .filter_map(|data| serde_json::from_str::<serde_json::Value>(data.trim()).ok())
        .any(|value| {
            let result = &value["result"];
            result["kind"] == "status-update"
                && result["final"] == false
                && result["status"]["message"]["parts"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|part| part["kind"] == "data"))
        })
}

/// The echo spec without a long-running input: resubscribe replays a
/// completed sample task.
fn completed_only_spec() -> ConformanceSpec {
    ConformanceSpec::from_yaml_str(
        r#"
operations:
  - name: say
    inputSchema: { type: object }
    outputSchema: { type: object }
    sampleInput: { text: hello }
configBundle: {}
"#,
    )
    .unwrap()
}

/// Runs the suite against the echo agent behind an [`event_filter`].
async fn filtered_report(spec: ConformanceSpec, strip: Strip) -> crate::report::Report {
    let echo = EchoAgent::start().await.unwrap();
    let filtered = event_filter(echo.url().clone(), strip).await;
    Conformance::new(spec)
        .with_timeouts(Timeouts::for_tests())
        .run(&UrlRuntime::new(filtered), "echo:latest")
        .await
}

#[tokio::test]
async fn an_event_less_agent_resubscribes_a_completed_task() {
    let report = filtered_report(completed_only_spec(), Strip::Every).await;
    let outcomes = outcomes(&report);
    assert_eq!(
        outcomes["events"],
        CheckStatus::Skip,
        "{}",
        report.to_human()
    );
    assert_eq!(
        outcomes["resubscribe"],
        CheckStatus::Pass,
        "{}",
        report.to_human()
    );
    assert!(report.passed(), "{}", report.to_human());
}

#[tokio::test]
async fn an_event_less_agent_resubscribes_a_running_task() {
    let report = filtered_report(echo_spec(), Strip::Every).await;
    assert_eq!(
        outcomes(&report)["resubscribe"],
        CheckStatus::Pass,
        "{}",
        report.to_human()
    );
    assert!(report.passed(), "{}", report.to_human());
}

#[tokio::test]
async fn a_replay_that_drops_a_completed_tasks_event_fails() {
    let report = filtered_report(completed_only_spec(), Strip::Resubscribe).await;
    assert_eq!(outcomes(&report)["resubscribe"], CheckStatus::Fail);
    assert!(
        detail(&report, "resubscribe").contains("events replayed: 0 of 1"),
        "{}",
        detail(&report, "resubscribe")
    );
}

#[tokio::test]
async fn a_replay_that_drops_a_running_tasks_event_fails() {
    let report = filtered_report(echo_spec(), Strip::Resubscribe).await;
    assert_eq!(outcomes(&report)["resubscribe"], CheckStatus::Fail);
    assert!(
        detail(&report, "resubscribe").contains("events replayed: 0 of 1"),
        "{}",
        detail(&report, "resubscribe")
    );
}
