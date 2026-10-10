//! Logging and tracing for the Daimyo binaries (§15.4).
//!
//! [`init`] installs the process's one global subscriber: JSON logs on stderr
//! and, when an OTLP endpoint is configured, an OpenTelemetry layer exporting
//! spans over OTLP/HTTP. Both layers sit on the same registry, so a span is
//! logged and exported alike.
//!
//! Log lines are flat JSON objects ([`FlatJson`]): `timestamp`, `level`,
//! `target`, `message`, the event's fields, and the fields of every span the
//! event is inside. A task-scoped span carrying `task_id`, `org`, `project`,
//! `agent` and `trace_id` therefore puts those keys on every line logged
//! under it.
//!
//! The W3C `traceparent` helpers ([`parse_traceparent`], [`traceparent_of`],
//! [`set_remote_parent`]) carry trace context across the A2A calls, the pod
//! environment and the sidecar's proxies; [`start_span_with_ids`] starts a
//! span with ids chosen by the caller, so a task's root span has the ids every
//! replica derives from the task id.

#![warn(missing_docs)]

use std::cell::Cell;

use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceId, TracerProvider as _};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{IdGenerator, RandomIdGenerator, SdkTracerProvider, SpanExporter};
use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::{JsonFields, Writer};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, FormattedFields, MakeWriter};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

/// The installed telemetry: keeps the tracer provider so pending spans can
/// be flushed before the process exits.
#[derive(Debug)]
pub struct Telemetry {
    provider: Option<SdkTracerProvider>,
}

impl Telemetry {
    /// Whether spans are exported over OTLP.
    pub fn exporting(&self) -> bool {
        self.provider.is_some()
    }

    /// Flushes and stops the exporter. Blocks until the last batch is sent
    /// or the exporter's timeout passes; call it once, at exit.
    pub fn shutdown(self) {
        if let Some(provider) = self.provider
            && let Err(err) = provider.shutdown()
        {
            eprintln!("otlp exporter shutdown failed: {err}");
        }
    }
}

/// Installs the global subscriber for `service`: flat JSON logs on stderr,
/// filtered by `RUST_LOG` (default `info`), plus OTLP/HTTP span export to
/// `otlp_endpoint` (a full URL such as `http://collector:4318/v1/traces`)
/// when one is given.
///
/// An exporter that cannot be built is logged and skipped: telemetry never
/// prevents serving. A second call keeps the first subscriber.
pub fn init(service: &'static str, otlp_endpoint: Option<&str>) -> Telemetry {
    let (provider, failure) = match otlp_endpoint.filter(|endpoint| !endpoint.is_empty()) {
        None => (None, None),
        Some(endpoint) => match otlp_exporter(endpoint) {
            Ok(exporter) => (Some(tracer_provider(service, exporter)), None),
            Err(err) => (None, Some(err)),
        },
    };
    let installed = subscriber(service, std::io::stderr, provider.as_ref())
        .try_init()
        .is_ok();
    if !installed {
        eprintln!("a global tracing subscriber was already installed; {service} keeps it");
    }
    if let Some(provider) = &provider {
        opentelemetry::global::set_tracer_provider(provider.clone());
        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
        tracing::info!(endpoint = otlp_endpoint, "otlp exporter installed");
    }
    if let Some(err) = failure {
        tracing::warn!(endpoint = otlp_endpoint, error = %err, "otlp exporter not installed");
    }
    Telemetry { provider }
}

/// The subscriber [`init`] installs, writing logs to `writer` and exporting
/// spans through `provider` when given. Tests scope it with
/// [`tracing::subscriber::with_default`].
pub fn subscriber<W>(
    service: &'static str,
    writer: W,
    provider: Option<&SdkTracerProvider>,
) -> impl Subscriber + Send + Sync + for<'a> LookupSpan<'a>
where
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt::layer()
        .fmt_fields(JsonFields::new())
        .event_format(FlatJson)
        .with_writer(writer);
    let spans = provider.map(|provider| {
        tracing_opentelemetry::layer().with_tracer(provider.tracer(service))
    });
    tracing_subscriber::registry()
        .with(filter)
        .with(logs)
        .with(spans)
}

/// A batching tracer provider for `service` over `exporter`, with the id
/// generator [`start_span_with_ids`] relies on.
pub fn tracer_provider<E>(service: &'static str, exporter: E) -> SdkTracerProvider
where
    E: SpanExporter + 'static,
{
    SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_id_generator(PresetIds::default())
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(service)
                .build(),
        )
        .build()
}

/// The OTLP/HTTP (protobuf) span exporter for `endpoint`.
fn otlp_exporter(
    endpoint: &str,
) -> Result<opentelemetry_otlp::SpanExporter, opentelemetry_otlp::ExporterBuildError> {
    opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .build()
}

thread_local! {
    /// The trace id the next span started on this thread must use.
    static PRESET_TRACE: Cell<Option<TraceId>> = const { Cell::new(None) };
    /// The span id the next span started on this thread must use.
    static PRESET_SPAN: Cell<Option<SpanId>> = const { Cell::new(None) };
}

/// Random ids, except for the one span [`start_span_with_ids`] starts.
#[derive(Debug, Default)]
struct PresetIds(RandomIdGenerator);

impl IdGenerator for PresetIds {
    fn new_trace_id(&self) -> TraceId {
        PRESET_TRACE
            .with(Cell::take)
            .unwrap_or_else(|| self.0.new_trace_id())
    }

    fn new_span_id(&self) -> SpanId {
        PRESET_SPAN
            .with(Cell::take)
            .unwrap_or_else(|| self.0.new_span_id())
    }
}

/// Starts the root span `make` creates with exactly `trace_id` and `span_id`.
///
/// `make` must create a span without a parent (`parent: None`); its
/// OpenTelemetry span is started here, on this thread, so the ids apply to it
/// and to nothing else. Without an OpenTelemetry layer the span is returned
/// unchanged.
pub fn start_span_with_ids(
    trace_id: TraceId,
    span_id: SpanId,
    make: impl FnOnce() -> tracing::Span,
) -> tracing::Span {
    PRESET_TRACE.with(|cell| cell.set(Some(trace_id)));
    PRESET_SPAN.with(|cell| cell.set(Some(span_id)));
    let span = make();
    // A span without a parent must not inherit the caller's span either.
    let _ = span.set_parent(opentelemetry::Context::new());
    let _ = span.context();
    PRESET_TRACE.with(|cell| cell.set(None));
    PRESET_SPAN.with(|cell| cell.set(None));
    span
}

/// The span context of a W3C `traceparent` value, when it is valid.
pub fn parse_traceparent(value: &str) -> Option<SpanContext> {
    struct One<'a>(&'a str);
    impl Extractor for One<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            (key == "traceparent").then_some(self.0)
        }
        fn keys(&self) -> Vec<&str> {
            vec!["traceparent"]
        }
    }
    let context = TraceContextPropagator::new().extract(&One(value.trim()));
    let span_context = context.span().span_context().clone();
    span_context.is_valid().then_some(span_context)
}

/// The W3C `traceparent` value of `span_context`.
pub fn format_traceparent(span_context: &SpanContext) -> String {
    format!(
        "00-{:032x}-{:016x}-{:02x}",
        span_context.trace_id(),
        span_context.span_id(),
        span_context.trace_flags().to_u8()
    )
}

/// The `traceparent` of `span`'s OpenTelemetry span; `None` when spans are
/// not exported (no OpenTelemetry layer) or the span is disabled.
pub fn traceparent_of(span: &tracing::Span) -> Option<String> {
    let context = span.context();
    let span_ref = context.span();
    let span_context = span_ref.span_context();
    span_context
        .is_valid()
        .then(|| format_traceparent(span_context))
}

/// Makes the remote span `traceparent` names the parent of `span`, which
/// must not have been entered yet. Returns whether `traceparent` was valid.
pub fn set_remote_parent(span: &tracing::Span, traceparent: &str) -> bool {
    let Some(remote) = parse_traceparent(traceparent) else {
        return false;
    };
    let _ = span.set_parent(opentelemetry::Context::new().with_remote_span_context(remote));
    true
}

/// Formats each event as one flat JSON object (§15.4).
///
/// Keys: `timestamp` (RFC 3339, UTC), `level`, `target`, `message`, the
/// fields of every enclosing span from the root inwards, then the event's
/// own fields; an inner value replaces an outer one of the same name.
/// Requires span fields recorded as JSON ([`JsonFields`]).
#[derive(Clone, Copy, Debug, Default)]
pub struct FlatJson;

impl<S, N> FormatEvent<S, N> for FlatJson
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> std::fmt::Result {
        let mut line = Map::new();
        if let Some(scope) = ctx.event_scope() {
            for span in scope.from_root() {
                let extensions = span.extensions();
                let Some(fields) = extensions.get::<FormattedFields<N>>() else {
                    continue;
                };
                if let Ok(Value::Object(fields)) = serde_json::from_str::<Value>(fields.as_str()) {
                    line.extend(fields);
                }
            }
        }
        event.record(&mut JsonVisitor(&mut line));
        let metadata = event.metadata();
        line.insert(
            "timestamp".to_owned(),
            Value::String(
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            ),
        );
        line.insert(
            "level".to_owned(),
            Value::String(metadata.level().to_string()),
        );
        line.insert(
            "target".to_owned(),
            Value::String(metadata.target().to_owned()),
        );
        writeln!(writer, "{}", Value::Object(line))
    }
}

/// Records event fields into a JSON map.
struct JsonVisitor<'a>(&'a mut Map<String, Value>);

impl Visit for JsonVisitor<'_> {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().to_owned(), Value::from(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_owned(), Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_owned(), Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_owned(), Value::from(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), Value::from(value));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.0
            .insert(field.name().to_owned(), Value::from(value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_owned(), Value::from(format!("{value:?}")));
    }
}

#[cfg(test)]
mod tests;
