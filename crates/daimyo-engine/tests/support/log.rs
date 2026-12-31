use serde_json::{Value, json};
use std::sync::Arc;
/// Captures structured tracing events as JSON-like field maps for assertions
/// on `machine state timeout fired` and related logs.
#[derive(Clone, Default)]
pub struct LogCapture(Arc<std::sync::Mutex<Vec<serde_json::Map<String, Value>>>>);

impl LogCapture {
    /// Captures what the current thread logs until the guard drops.
    ///
    /// With a single scoped subscriber alive, a callsite that another test's
    /// thread reaches first is cached as disabled for every thread. A second
    /// subscriber, never made a default, keeps tracing asking all of them.
    pub fn capture_current_thread(&self) -> tracing::subscriber::DefaultGuard {
        use tracing_subscriber::layer::SubscriberExt;
        static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        SECOND.get_or_init(|| tracing::Dispatch::new(tracing_subscriber::registry()));
        tracing::subscriber::set_default(tracing_subscriber::registry().with(self.clone()))
    }

    pub fn events(&self, message: &str) -> Vec<serde_json::Map<String, Value>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.get("message").and_then(Value::as_str) == Some(message))
            .cloned()
            .collect()
    }
}

struct JsonMapVisitor<'a>(&'a mut serde_json::Map<String, Value>);

impl tracing::field::Visit for JsonMapVisitor<'_> {
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().to_owned(), json!(value));
    }
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().to_owned(), json!(value));
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_owned(), json!(value));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), json!(value));
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_owned(), json!(format!("{value:?}")));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut map = serde_json::Map::new();
        event.record(&mut JsonMapVisitor(&mut map));
        self.0.lock().unwrap().push(map);
    }
}
