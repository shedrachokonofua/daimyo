//! Pure and wiremock tests for MCP SEP-3415 event reading, unattended read
//! enforcement, cursor codecs, progress matchers, and dry-run explanation.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use daimyo_broker::StaticSecrets;
use daimyo_types::crd::{GrantSpec, HttpGrant, McpGrant};
use daimyo_types::events::CloudEvent;
use daimyo_types::tool_policy::{McpEventPermission, McpTool, ToolPolicy, ToolPolicyEntry};
use daimyo_types::trigger_source::{
    ActiveHours, HeartbeatPolicy, InactivityPolicy, McpEventMode, McpEventSource, ObservedReader,
    ProgressMatcher,
};
use daimyo_workflow::call::{default_http_client, execute_observed_read};
use daimyo_workflow::mcp_event_client::{McpEventError, fetch_mcp_events};
use daimyo_workflow::native_events::{decode_cursor, encode_cursor};
use daimyo_workflow::observation::{explain_sample, is_qualifying_progress};
use serde_json::{Map, json};
use url::Url;
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn make_mcp_grant(
    uri: &str,
    tools: Option<Vec<McpTool>>,
    events: Option<Vec<McpEventPermission>>,
) -> McpGrant {
    McpGrant {
        optional: false,
        on_demand: false,
        url: Url::parse(&format!("{uri}/mcp")).unwrap(),
        auth: None,
        tools,
        files: None,
        events,
    }
}

#[tokio::test]
async fn mcp_event_client_refuses_undeclared_event_without_http() {
    let server = MockServer::start().await;
    let grant = make_mcp_grant(&server.uri(), None, None);
    let src = McpEventSource {
        grant: "ext".into(),
        event: "alerts.events".into(),
        arguments: BTreeMap::new(),
        mode: McpEventMode::Poll,
        max_events: Some(10),
        poll_interval: None,
    };
    let err = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grant,
        &src,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, McpEventError::Forbidden(_)));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn mcp_event_client_auto_falls_back_from_stream_to_poll_and_preserves_truncation() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("mcp-method", "events/stream"))
        .respond_with(ResponseTemplate::new(405))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("mcp-method", "events/poll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "events": [{
                    "id": "ev-1",
                    "eventType": "alert.opened",
                    "sequence": 7,
                    "timestamp": "2026-12-31T18:00:00Z",
                    "data": { "severity": "high" }
                }],
                "cursor": "cur-7",
                "hasMore": true,
                "truncated": true,
                "nextPollMs": 250
            }
        })))
        .mount(&server)
        .await;

    let grant = make_mcp_grant(
        &server.uri(),
        None,
        Some(vec![McpEventPermission::Plain("alert.*".into())]),
    );
    let src = McpEventSource {
        grant: "ext".into(),
        event: "alert.events".into(),
        arguments: BTreeMap::new(),
        mode: McpEventMode::Auto,
        max_events: Some(50),
        poll_interval: None,
    };
    let batch = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grant,
        &src,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(batch.mode, "poll");
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].upstream_id, "ev-1");
    assert_eq!(batch.next_cursor.as_deref(), Some("cur-7"));
    assert!(batch.has_more);
    assert!(batch.truncated);
    assert_eq!(batch.next_poll_ms, 250);
}

#[tokio::test]
async fn mcp_event_client_streams_sse_and_ignores_heartbeats() {
    let server = MockServer::start().await;
    let sse = concat!(
        "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/events/active\",\"params\":{\"cursor\":\"c0\",\"truncated\":false}}\n\n",
        "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/events/heartbeat\",\"params\":{}}\n\n",
        "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/events/event\",\"params\":{\"id\":\"e9\",\"cursor\":\"c9\",\"eventType\":\"x.y\",\"sequence\":9,\"data\":{\"ok\":true}}}\n\n"
    );
    Mock::given(method("POST"))
        .and(header("mcp-method", "events/stream"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse.as_bytes().to_vec(), "text/event-stream"),
        )
        .mount(&server)
        .await;

    let grant = make_mcp_grant(
        &server.uri(),
        None,
        Some(vec![McpEventPermission::Plain("x.events".into())]),
    );
    let src = McpEventSource {
        grant: "ext".into(),
        event: "x.events".into(),
        arguments: BTreeMap::new(),
        mode: McpEventMode::Stream,
        max_events: Some(10),
        poll_interval: None,
    };
    let batch = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grant,
        &src,
        Some("c0"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(batch.mode, "stream");
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].upstream_id, "e9");
    assert_eq!(batch.next_cursor.as_deref(), Some("c9"));
}

#[tokio::test]
async fn mcp_event_client_maps_429_retry_after_and_403() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "3"))
        .mount(&server)
        .await;
    let grant = make_mcp_grant(
        &server.uri(),
        None,
        Some(vec![McpEventPermission::Plain("a".into())]),
    );
    let src = McpEventSource {
        grant: "ext".into(),
        event: "a".into(),
        arguments: BTreeMap::new(),
        mode: McpEventMode::Poll,
        max_events: None,
        poll_interval: None,
    };
    let err = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grant,
        &src,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    match err {
        McpEventError::Retryable { retry_after_ms, .. } => assert_eq!(retry_after_ms, 3000),
        other => panic!("expected retryable, got {other:?}"),
    }
}

#[tokio::test]
async fn observed_read_enforces_http_get_and_mcp_read_only() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "content": [{ "type": "text", "text": "ok" }] }
        })))
        .mount(&server)
        .await;

    let grants = vec![
        GrantSpec {
            name: "api".into(),
            model: None,
            git: None,
            http: Some(HttpGrant {
                base_url: Url::parse(&server.uri()).unwrap(),
                auth: None,
                path_prefixes: vec!["/status".into()],
                internal: false,
            }),
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        },
        GrantSpec {
            name: "svc".into(),
            model: None,
            git: None,
            http: None,
            mcp: Some(make_mcp_grant(
                &server.uri(),
                Some(vec![
                    McpTool::Entry(ToolPolicyEntry {
                        name: "read_status".into(),
                        policy: ToolPolicy::Allow,
                        when: None,
                        read_only: true,
                    }),
                    McpTool::Entry(ToolPolicyEntry {
                        name: "mutate".into(),
                        policy: ToolPolicy::Allow,
                        when: None,
                        read_only: false,
                    }),
                    McpTool::Entry(ToolPolicyEntry {
                        name: "ask_read".into(),
                        policy: ToolPolicy::Ask,
                        when: None,
                        read_only: true,
                    }),
                ]),
                None,
            )),
            s3: None,
            tunnel: None,
            kubernetes: None,
        },
    ];

    let post_err = execute_observed_read(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grants,
        &ObservedReader::Http {
            grant: "api".into(),
            method: Some("POST".into()),
            path: "/status".into(),
            headers: BTreeMap::new(),
        },
        Duration::from_secs(5),
        "test",
    )
    .await;
    assert!(post_err.is_err());

    let mutate_err = execute_observed_read(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grants,
        &ObservedReader::Mcp {
            grant: "svc".into(),
            tool: "mutate".into(),
            arguments: Map::new(),
        },
        Duration::from_secs(5),
        "test",
    )
    .await;
    assert!(mutate_err.is_err());

    let ask_err = execute_observed_read(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grants,
        &ObservedReader::Mcp {
            grant: "svc".into(),
            tool: "ask_read".into(),
            arguments: Map::new(),
        },
        Duration::from_secs(5),
        "test",
    )
    .await;
    assert!(ask_err.is_err());

    let ok = execute_observed_read(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grants,
        &ObservedReader::Mcp {
            grant: "svc".into(),
            tool: "read_status".into(),
            arguments: Map::new(),
        },
        Duration::from_secs(5),
        "test",
    )
    .await;
    assert!(ok.is_ok());
}

#[test]
fn native_cursor_round_trips_and_rejects_mismatched_target() {
    let cur = encode_cursor("machine", "01HOST", 42);
    assert_eq!(decode_cursor(&cur, "machine", "01HOST").unwrap(), 42);
    assert!(decode_cursor(&cur, "task", "01HOST").is_err());
    assert!(decode_cursor(&cur, "machine", "01OTHER").is_err());
}

#[test]
fn explain_sample_handles_filter_active_hours_self_loop_and_progress() {
    let policy = HeartbeatPolicy {
        active_hours: Some(ActiveHours {
            timezone: "UTC".into(),
            days: vec![1, 2, 3, 4, 5],
            start: "09:00".into(),
            end: "17:00".into(),
        }),
        inactivity: Some(InactivityPolicy {
            threshold: daimyo_types::crd::Duration::from_secs(900),
            progress: ProgressMatcher {
                kinds: vec!["daimyo.task.event.v1".into()],
                names: Vec::new(),
                filter: Some("event.data.ok == true".into()),
                ignore_senders: vec!["monitor".into()],
                terminal_kinds: vec!["daimyo.task.done".into()],
            },
            recheck: None,
            escalation_key: None,
        }),
        ..HeartbeatPolicy::default()
    };
    let in_hours = Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap();
    let off_hours = Utc.with_ymd_and_hms(2026, 7, 6, 22, 0, 0).unwrap();

    let ev = CloudEvent::new(
        "/orgs/a/projects/p",
        "tasks/1",
        "daimyo.task.event.v1",
        5,
        json!({"ok": true, "msg": "step"}),
    );
    let out = explain_sample(
        Some("event.data.ok == true"),
        Some("{\"m\": event.data.msg}"),
        Some(&policy),
        Some("observations/s1"),
        &ev,
        Some("engine"),
        in_hours,
    );
    assert!(out.would_deliver);
    assert!(out.counts_as_progress);
    assert_eq!(out.projected_input, Some(json!({"m": "step"})));

    let off = explain_sample(
        Some("event.data.ok == true"),
        None,
        Some(&policy),
        None,
        &ev,
        Some("engine"),
        off_hours,
    );
    assert!(!off.would_deliver);
    assert_eq!(off.disposition, "suppressed_active_hours");

    let self_ev = CloudEvent::new(
        "observations/s1",
        "tasks/1",
        "daimyo.task.event.v1",
        6,
        json!({"ok": true}),
    );
    let self_out = explain_sample(
        None,
        None,
        Some(&policy),
        Some("observations/s1"),
        &self_ev,
        None,
        in_hours,
    );
    assert!(!self_out.would_deliver);
    assert_eq!(self_out.disposition, "suppressed_self");
    assert!(!self_out.counts_as_progress);

    let keepalive = CloudEvent::new(
        "/orgs/a/projects/p",
        "tasks/1",
        "daimyo.task.keepalive",
        7,
        json!({"ok": true}),
    );
    assert!(!is_qualifying_progress(
        &policy.inactivity.as_ref().unwrap().progress,
        &keepalive,
        Some("engine"),
        Some("observations/s1"),
    ));
}

#[tokio::test]
async fn mcp_event_client_sends_mcp_name_parses_event_id_and_rejects_missing_events_array() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("mcp-method", "events/poll"))
        .and(header("mcp-name", "approval.events"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "events": [{
                    "eventId": "srv-ev-42",
                    "name": "approval.events",
                    "timestamp": "2026-12-31T18:00:00Z",
                    "data": {
                        "eventType": "daimyo.approval.v1",
                        "sequence": 42,
                        "data": { "id": "ap1", "state": "open" }
                    }
                }],
                "cursor": "cur-42",
                "hasMore": false,
                "truncated": false
            }
        })))
        .mount(&server)
        .await;

    let grant = make_mcp_grant(
        &server.uri(),
        None,
        Some(vec![McpEventPermission::Plain("approval.events".into())]),
    );
    let src = McpEventSource {
        grant: "ext".into(),
        event: "approval.events".into(),
        arguments: BTreeMap::new(),
        mode: McpEventMode::Poll,
        max_events: Some(10),
        poll_interval: None,
    };
    let batch = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grant,
        &src,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].upstream_id, "srv-ev-42");
    assert_eq!(batch.events[0].event.r#type, "daimyo.approval.v1");
    assert_eq!(batch.events[0].event.sequence, 42);

    // Missing `events` array must fail explicitly as `invalid_response`, not empty success.
    let bad_server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "cursor": "cur-99" }
        })))
        .mount(&bad_server)
        .await;
    let bad_grant = make_mcp_grant(
        &bad_server.uri(),
        None,
        Some(vec![McpEventPermission::Plain("approval.events".into())]),
    );
    let err = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &bad_grant,
        &src,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, McpEventError::Degraded { code, .. } if code == "invalid_response"));
}

#[tokio::test]
async fn mcp_event_client_idle_stream_returns_ok_and_preserves_cursor() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
            let body = "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/events/active\",\"params\":{\"cursor\":\"c42\",\"truncated\":false}}\n\n";
            let chunk = format!("{:x}\r\n{body}\r\n", body.len());
            let _ = socket.write_all(header.as_bytes()).await;
            let _ = socket.write_all(chunk.as_bytes()).await;
            let _ = socket.flush().await;
            // Stay idle past client's read window to verify H12 fix!
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });

    let grant = make_mcp_grant(
        &format!("http://{addr}"),
        None,
        Some(vec![McpEventPermission::Plain("x.events".into())]),
    );
    let src = McpEventSource {
        grant: "ext".into(),
        event: "x.events".into(),
        arguments: BTreeMap::new(),
        mode: McpEventMode::Stream,
        max_events: Some(10),
        poll_interval: None,
    };
    let batch = fetch_mcp_events(
        &default_http_client(),
        &StaticSecrets::default(),
        None,
        None,
        None,
        &grant,
        &src,
        Some("c41"),
        Duration::from_millis(600),
    )
    .await
    .expect("idle SSE stream must succeed cleanly and keep cursor");
    assert_eq!(batch.mode, "stream");
    assert!(batch.events.is_empty());
    assert_eq!(batch.next_cursor.as_deref(), Some("c42"));
    server.abort();
}
