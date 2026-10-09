//! Trace context for a task's root span (§15.4).
//!
//! [`TraceContext`] carries the W3C `traceparent` of the task: it is read from
//! the `TRACEPARENT` environment at admission (or generated when absent),
//! stored on the task's launch environment, and forwarded on the A2A request
//! headers and in [`crate::deps::EngineDeps`]-driven spans.

use daimyo_types::contract::env;

/// The traceparent of one task's root span.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceContext {
    traceparent: String,
}

impl TraceContext {
    /// Reads the traceparent from the environment, generating one when absent.
    ///
    /// A generated value is a valid W3C `traceparent` with a random trace id
    /// and span id, version `00` and flags `01` (sampled).
    pub fn from_env() -> Self {
        let traceparent = std::env::var(env::TRACEPARENT)
            .ok()
            .filter(|value| is_traceparent(value))
            .unwrap_or_else(generate);
        Self { traceparent }
    }

    /// A context carrying exactly `traceparent`.
    pub fn new(traceparent: impl Into<String>) -> Self {
        Self {
            traceparent: traceparent.into(),
        }
    }

    /// The W3C `traceparent` header value.
    pub fn traceparent(&self) -> &str {
        &self.traceparent
    }

    /// The trace id (the middle 32 hex chars), for log correlation.
    pub fn trace_id(&self) -> &str {
        self.traceparent
            .split('-')
            .nth(1)
            .unwrap_or(&self.traceparent)
    }
}

/// Whether `value` parses as a W3C `traceparent` (`00-<32hex>-<16hex>-<2hex>`).
fn is_traceparent(value: &str) -> bool {
    let parts: Vec<&str> = value.split('-').collect();
    parts.len() == 4
        && parts[0].len() == 2
        && parts[1].len() == 32
        && parts[2].len() == 16
        && parts[3].len() == 2
        && parts
            .iter()
            .all(|part| part.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Generates a sampled `00` traceparent with a random trace and span id.
fn generate() -> String {
    let trace: [u8; 16] = rand::random();
    let span: [u8; 8] = rand::random();
    format!("00-{}-{}-01", hex::encode(trace), hex::encode(span))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_traceparents_parse() {
        for _ in 0..16 {
            assert!(is_traceparent(&generate()));
        }
    }

    #[test]
    fn malformed_values_are_rejected() {
        for value in [
            "",
            "00-xyz",
            "00-00000000000000000000000000000000-0000000000000000-01-extra",
        ] {
            assert!(!is_traceparent(value), "{value} must not parse");
        }
    }
}
