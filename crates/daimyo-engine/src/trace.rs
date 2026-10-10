//! Trace context of a task (§15.4).
//!
//! Every task has one trace. Its trace id and its root span id are derived
//! from the task id ([`TraceContext::for_task`]), so every replica that ever
//! touches the task (admission, the supervisor, an adopter after a crash)
//! names the same trace without storing or passing anything. Admission
//! starts the root span with exactly those ids ([`TraceContext::record_root`]);
//! the supervisor's spans are its children ([`TraceContext::span`]); the A2A
//! requests carry the root's `traceparent` header and the pod gets it as
//! `TRACEPARENT`, which the sidecar continues on every proxied call.

use daimyo_types::ids::TaskId;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use sha2::{Digest, Sha256};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The trace of one task: its trace id and its root span id.
#[derive(Clone, Debug, PartialEq)]
pub struct TraceContext {
    root: SpanContext,
}

impl TraceContext {
    /// The trace of `task`, derived from its id: the first 16 bytes of
    /// `SHA-256("daimyo.task.trace/<task>")` are the trace id, the next 8 the
    /// root span id. Sampled, so collectors keep every task's trace.
    pub fn for_task(task: &TaskId) -> Self {
        let digest = Sha256::digest(format!("daimyo.task.trace/{task}").as_bytes());
        let mut trace = [0u8; 16];
        trace.copy_from_slice(&digest[..16]);
        let mut span = [0u8; 8];
        span.copy_from_slice(&digest[16..24]);
        // All-zero ids are invalid in W3C trace context.
        trace[15] |= u8::from(trace == [0; 16]);
        span[7] |= u8::from(span == [0; 8]);
        Self {
            root: SpanContext::new(
                TraceId::from_bytes(trace),
                SpanId::from_bytes(span),
                TraceFlags::SAMPLED,
                true,
                TraceState::default(),
            ),
        }
    }

    /// The W3C `traceparent` naming the task's root span.
    pub fn traceparent(&self) -> String {
        daimyo_telemetry::format_traceparent(&self.root)
    }

    /// The trace id (32 lowercase hex chars), for log correlation.
    pub fn trace_id(&self) -> String {
        format!("{:032x}", self.root.trace_id())
    }

    /// Starts and ends the task's root span `task`, with the derived ids.
    ///
    /// Called once, by admission, inside the admitting request's span: the
    /// root starts a new trace and links back to that request's span.
    pub fn record_root(
        &self,
        task: &TaskId,
        org: &str,
        project: &str,
        agent: &str,
        operation: &str,
    ) {
        let request = tracing::Span::current()
            .context()
            .span()
            .span_context()
            .clone();
        let root = daimyo_telemetry::start_span_with_ids(
            self.root.trace_id(),
            self.root.span_id(),
            || {
                tracing::info_span!(
                    parent: None,
                    "task",
                    task_id = %task,
                    org,
                    project,
                    agent,
                    operation,
                    trace_id = %self.trace_id(),
                )
            },
        );
        root.add_link(request);
    }

    /// A span `task.supervise` under the task's root, carrying the §15.4 log
    /// fields: every line logged inside it has `task_id`, `org`, `project`,
    /// `agent` and `trace_id`.
    pub fn span(&self, task: &TaskId, org: &str, project: &str, agent: &str) -> tracing::Span {
        let span = tracing::info_span!(
            "task.supervise",
            task_id = %task,
            org,
            project,
            agent,
            trace_id = %self.trace_id(),
        );
        let _ = span
            .set_parent(opentelemetry::Context::new().with_remote_span_context(self.root.clone()));
        span
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_always_has_the_same_valid_traceparent() {
        let task = TaskId::generate();
        let first = TraceContext::for_task(&task);
        let again = TraceContext::for_task(&task);
        assert_eq!(first.traceparent(), again.traceparent());
        let parsed =
            daimyo_telemetry::parse_traceparent(&first.traceparent()).expect("a W3C traceparent");
        assert!(parsed.is_sampled());
        assert_eq!(first.trace_id(), format!("{:032x}", parsed.trace_id()));
        assert_ne!(
            TraceContext::for_task(&TaskId::generate()).trace_id(),
            first.trace_id(),
            "tasks do not share traces"
        );
    }
}
