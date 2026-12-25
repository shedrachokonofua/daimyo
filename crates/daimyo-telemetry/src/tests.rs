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

#[test]
fn trace_headers_carry_the_span_and_the_run() {
    let exporter = InMemorySpanExporter::default();
    let provider = tracer_provider("test", exporter);
    let headers = tracing::subscriber::with_default(
        subscriber("test", Buffer::default(), Some(&provider)),
        || {
            let root =
                start_span_with_ids(TRACE, SPAN, || tracing::info_span!(parent: None, "task"));
            TraceHeaders::new(&root, "01RUN x")
        },
    );
    let pairs: Vec<_> = headers.iter().collect();
    assert!(
        pairs.contains(&(
            "traceparent",
            "00-11111111111111111111111111111111-2222222222222222-01"
        )),
        "{pairs:?}"
    );
    // The value is percent-encoded the W3C way; the key is plain.
    assert!(
        pairs.contains(&("baggage", "gen_ai.conversation.id=01RUN%20x")),
        "{pairs:?}"
    );
    assert_eq!(pairs.len(), 2, "no empty tracestate: {pairs:?}");
}

#[test]
fn trace_headers_without_an_exported_span_still_name_the_run() {
    let headers =
        tracing::subscriber::with_default(subscriber("test", Buffer::default(), None), || {
            TraceHeaders::new(&tracing::info_span!("call"), "01RUN")
        });
    let pairs: Vec<_> = headers.iter().collect();
    assert_eq!(pairs, vec![("baggage", "gen_ai.conversation.id=01RUN")]);
}

#[test]
fn relayed_baggage_keeps_the_callers_entries_and_names_the_run() {
    let headers =
        tracing::subscriber::with_default(subscriber("test", Buffer::default(), None), || {
            TraceHeaders::continuing(
                &tracing::info_span!("call"),
                "01RUN",
                Some("user=ana,gen_ai.conversation.id=spoofed"),
            )
        });
    let (_, baggage) = headers.iter().find(|(name, _)| *name == "baggage").unwrap();
    let mut entries: Vec<_> = baggage.split(',').collect();
    entries.sort_unstable();
    assert_eq!(entries, ["gen_ai.conversation.id=01RUN", "user=ana"]);
}

#[test]
fn a_derived_root_is_stable_valid_and_its_own() {
    let root = task_root("01J9Z8GYB2M3N4P5Q6R7S8T9V0");
    assert_eq!(root, task_root("01J9Z8GYB2M3N4P5Q6R7S8T9V0"));
    assert!(root.is_valid() && root.is_sampled());
    assert_ne!(
        root.trace_id(),
        task_root("01J9Z8GYB2M3N4P5Q6R7S8T9V1").trace_id()
    );
    assert_ne!(
        root.trace_id(),
        derived_root("daimyo.session.trace/01J9Z8GYB2M3N4P5Q6R7S8T9V0").trace_id()
    );
}

#[test]
fn trace_meta_replaces_trace_keys_and_keeps_the_rest() {
    let headers = TraceHeaders(vec![
        ("traceparent".to_owned(), "00-new".to_owned()),
        (
            "baggage".to_owned(),
            "gen_ai.conversation.id=01RUN".to_owned(),
        ),
    ]);
    let mut meta = serde_json::json!({
        "progressToken": 7,
        "traceparent": "00-old",
        "tracestate": "old=1",
    })
    .as_object()
    .cloned()
    .unwrap();
    headers.write_meta(&mut meta);
    assert_eq!(
        Value::Object(meta),
        serde_json::json!({
            "progressToken": 7,
            "traceparent": "00-new",
            "baggage": "gen_ai.conversation.id=01RUN",
        })
    );
}

fn span_attrs(
    spans: &[opentelemetry_sdk::trace::SpanData],
    name: &str,
) -> std::collections::BTreeMap<String, String> {
    let span = spans
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("missing span {name}"));
    span.attributes
        .iter()
        .map(|kv| (kv.key.as_str().to_owned(), kv.value.as_str().into_owned()))
        .collect()
}

#[test]
fn init_span_context_propagates_attribution_to_descendant_spans() {
    let exporter = InMemorySpanExporter::default();
    let provider = tracer_provider("daimyo-molecule", exporter.clone());
    tracing::subscriber::with_default(
        subscriber("daimyo-molecule", Buffer::default(), Some(&provider)),
        || {
            // Attributed swarm turn: remote parent + cicada/swarm/org/task_id attribution.
            let root =
                start_span_with_ids(TRACE, SPAN, || tracing::info_span!(parent: None, "turn"));
            let tp = traceparent_of(&root).expect("root traceparent");
            drop(root);

            let turn_span = tracing::info_span!("molecule_turn");
            assert!(init_span_context(
                &turn_span,
                Some(&tp),
                [
                    ("org".to_owned(), "personal".to_owned()),
                    ("task_id".to_owned(), "01TASK_ATTR".to_owned()),
                    ("cicada.intent_id".to_owned(), "42".to_owned()),
                    ("cicada.epoch".to_owned(), "3".to_owned()),
                    ("cicada.dispatch_kind".to_owned(), "intent".to_owned()),
                    ("daimyo.swarm.id".to_owned(), "01SWARM".to_owned()),
                    ("daimyo.swarm.alias".to_owned(), "builder-1".to_owned()),
                    ("daimyo.swarm.role".to_owned(), "builder".to_owned()),
                ],
            ));
            turn_span.in_scope(|| {
                let agent_span = tracing::info_span!("gen_ai.agent");
                agent_span.in_scope(|| {
                    let model_span = tracing::info_span!("gen_ai.model");
                    model_span.in_scope(|| {
                        let _call_span = tracing::info_span!("model_call").entered();
                    });
                });
            });
            drop(turn_span);

            // Unattributed non-Cicada turn: carries no cicada.* or daimyo.swarm.*,
            // and unprefixed/external baggage is never copied onto spans.
            let plain_span = tracing::info_span!(parent: None, "molecule_turn_plain");
            let mut plain_baggage = opentelemetry::baggage::Baggage::new();
            plain_baggage.insert("user", "ana");
            plain_baggage.insert("gen_ai.conversation.id", "spoofed");
            let _ =
                plain_span.set_parent(opentelemetry::Context::new().with_baggage(plain_baggage));
            init_span_context(
                &plain_span,
                None,
                [
                    ("org".to_owned(), "personal".to_owned()),
                    ("task_id".to_owned(), "01TASK_PLAIN".to_owned()),
                ],
            );
            plain_span.in_scope(|| {
                let _model_span = tracing::info_span!("gen_ai.model_plain").entered();
            });
            drop(plain_span);
        },
    );
    provider.force_flush().expect("spans flush");
    let spans = exporter.get_finished_spans().expect("finished spans");

    let turn = spans.iter().find(|s| s.name == "molecule_turn").unwrap();
    assert_eq!(turn.span_context.trace_id(), TRACE);
    assert_eq!(turn.parent_span_id, SPAN);

    for name in [
        "molecule_turn",
        "gen_ai.agent",
        "gen_ai.model",
        "model_call",
    ] {
        let attrs = span_attrs(&spans, name);
        assert_eq!(
            attrs.get("org").map(String::as_str),
            Some("personal"),
            "{name}"
        );
        assert_eq!(
            attrs.get("task_id").map(String::as_str),
            Some("01TASK_ATTR"),
            "{name}"
        );
        assert_eq!(
            attrs.get("cicada.intent_id").map(String::as_str),
            Some("42"),
            "{name}"
        );
        assert_eq!(
            attrs.get("cicada.epoch").map(String::as_str),
            Some("3"),
            "{name}"
        );
        assert_eq!(
            attrs.get("cicada.dispatch_kind").map(String::as_str),
            Some("intent"),
            "{name}"
        );
        assert_eq!(
            attrs.get("daimyo.swarm.id").map(String::as_str),
            Some("01SWARM"),
            "{name}"
        );
        assert_eq!(
            attrs.get("daimyo.swarm.alias").map(String::as_str),
            Some("builder-1"),
            "{name}"
        );
        assert_eq!(
            attrs.get("daimyo.swarm.role").map(String::as_str),
            Some("builder"),
            "{name}"
        );
    }

    let plain_attrs = span_attrs(&spans, "gen_ai.model_plain");
    assert_eq!(plain_attrs.get("org").map(String::as_str), Some("personal"));
    assert_eq!(
        plain_attrs.get("task_id").map(String::as_str),
        Some("01TASK_PLAIN")
    );
    assert!(!plain_attrs.keys().any(|k| k.starts_with("cicada.")));
    assert!(!plain_attrs.keys().any(|k| k.starts_with("daimyo.swarm.")));
    assert!(!plain_attrs.contains_key("user"));
    assert!(!plain_attrs.contains_key("gen_ai.conversation.id"));
}
