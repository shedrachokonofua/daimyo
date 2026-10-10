use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use opentelemetry::trace::{SpanId, TraceId};
use opentelemetry_sdk::trace::InMemorySpanExporter;
use parking_lot::Mutex;
use serde_json::Value;

use super::*;

/// A `MakeWriter` collecting every log line in memory.
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Buffer {
    fn lines(&self) -> Vec<Value> {
        let bytes = self.0.lock().clone();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("every line is JSON"))
            .collect()
    }
}

impl Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Buffer {
    type Writer = Buffer;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

const TRACE: TraceId = TraceId::from_bytes([0x11; 16]);
const SPAN: SpanId = SpanId::from_bytes([0x22; 8]);

#[test]
fn log_lines_are_flat_and_carry_the_task_span_fields() {
    let buffer = Buffer::default();
    tracing::subscriber::with_default(subscriber("test", buffer.clone(), None), || {
        let span = tracing::info_span!(
            "task",
            task_id = "01TASK",
            org = "qa",
            project = "marrow",
            agent = "echo",
            trace_id = "0123",
        );
        span.in_scope(|| tracing::info!(attempt = 2, "adopted task"));
    });
    let lines = buffer.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    let line = &lines[0];
    assert_eq!(line["message"], "adopted task");
    assert_eq!(line["task_id"], "01TASK");
    assert_eq!(line["org"], "qa");
    assert_eq!(line["project"], "marrow");
    assert_eq!(line["agent"], "echo");
    assert_eq!(line["trace_id"], "0123");
    assert_eq!(line["attempt"], 2);
    assert_eq!(line["level"], "INFO");
    assert!(
        line["timestamp"]
            .as_str()
            .is_some_and(|ts| ts.ends_with('Z'))
    );
}

#[test]
fn a_preset_root_and_its_remote_children_share_the_trace() {
    let exporter = InMemorySpanExporter::default();
    let provider = tracer_provider("test", exporter.clone());
    let traceparent = tracing::subscriber::with_default(
        subscriber("test", Buffer::default(), Some(&provider)),
        || {
            let root =
                start_span_with_ids(TRACE, SPAN, || tracing::info_span!(parent: None, "task"));
            let traceparent = traceparent_of(&root).expect("the root span is exported");
            drop(root);
            let child = tracing::info_span!("supervise");
            assert!(set_remote_parent(&child, &traceparent));
            child.in_scope(|| tracing::info!("inside"));
            drop(child);
            // A span started after the preset one gets fresh ids.
            let other = tracing::info_span!(parent: None, "other");
            assert_ne!(traceparent_of(&other), Some(traceparent.clone()));
            traceparent
        },
    );
    assert_eq!(
        traceparent,
        "00-11111111111111111111111111111111-2222222222222222-01"
    );
    provider.force_flush().expect("spans flush");
    let spans = exporter.get_finished_spans().expect("finished spans");
    let root = spans.iter().find(|span| span.name == "task").expect("root");
    assert_eq!(root.span_context.trace_id(), TRACE);
    assert_eq!(root.span_context.span_id(), SPAN);
    assert_eq!(root.parent_span_id, SpanId::INVALID);
    let child = spans
        .iter()
        .find(|span| span.name == "supervise")
        .expect("child");
    assert_eq!(child.span_context.trace_id(), TRACE);
    assert_eq!(child.parent_span_id, SPAN);
}

#[test]
fn traceparents_round_trip_and_garbage_is_rejected() {
    let value = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let parsed = parse_traceparent(value).expect("valid");
    assert_eq!(format_traceparent(&parsed), value);
    for garbage in [
        "",
        "00-xyz",
        "00-00000000000000000000000000000000-0000000000000000-01",
    ] {
        assert!(parse_traceparent(garbage).is_none(), "{garbage:?}");
    }
}

/// The path and body of every request a [`collector`] received.
type Received = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// A one-endpoint OTLP/HTTP collector: records each request's path and body.
fn collector() -> (String, Received) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the collector binds");
    let url = format!("http://{}/v1/traces", listener.local_addr().unwrap());
    let received = Arc::new(Mutex::new(Vec::new()));
    let sink = received.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let path = request_line
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            sink.lock().push((path, body));
            let _ = stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    (url, received)
}

#[test]
fn spans_reach_an_otlp_collector() {
    let (url, received) = collector();
    let exporter = otlp_exporter(&url).expect("the exporter builds");
    let provider = tracer_provider("daimyo-test", exporter);
    tracing::subscriber::with_default(
        subscriber("daimyo-test", Buffer::default(), Some(&provider)),
        || {
            let root = start_span_with_ids(
                TRACE,
                SPAN,
                || tracing::info_span!(parent: None, "collector-probe"),
            );
            root.in_scope(|| tracing::info!("probing"));
        },
    );
    provider.force_flush().expect("spans flush");
    let received = received.lock();
    assert!(!received.is_empty(), "the collector received an export");
    let (path, body) = &received[0];
    assert_eq!(path, "/v1/traces");
    let contains = |needle: &[u8]| body.windows(needle.len()).any(|window| window == needle);
    assert!(contains(b"collector-probe"), "the span name is exported");
    assert!(contains(b"daimyo-test"), "the service name is exported");
    assert!(contains(&[0x11; 16]), "the preset trace id is exported");
}
