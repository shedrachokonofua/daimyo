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
//!
//! A session's turns are tasks, so each turn has its own trace the same way,
//! whose root links to the session's root ([`TraceContext::record_turn_root`]);
//! the session's own trace ([`TraceContext::for_session`]) holds only that
//! root and whatever its pod does outside a turn. All of them name the session
//! as their `gen_ai.conversation.id`, which is what groups a session's turns.
//!
//! Each root is the run's OpenTelemetry GenAI `invoke_agent` span; its
//! `gen_ai.conversation.id` is the task or session id, the same id the
//! sidecar sends the MCP gateway as baggage.

use daimyo_types::ids::{SessionId, TaskId};
use opentelemetry::trace::{SpanContext, TraceContextExt};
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
        Self {
            root: daimyo_telemetry::task_root(task.as_str()),
        }
    }

    /// The trace of `session`, derived from its id exactly as a task's is,
    /// from `SHA-256("daimyo.session.trace/<session>")`.
    pub fn for_session(session: &SessionId) -> Self {
        Self::derive(&format!("daimyo.session.trace/{session}"))
    }

    /// The sampled trace whose ids are the leading bytes of `SHA-256(seed)`.
    fn derive(seed: &str) -> Self {
        Self {
            root: daimyo_telemetry::derived_root(seed),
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
    /// It is the OpenTelemetry GenAI `invoke_agent` span of the run, whose
    /// conversation id is the task id.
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
        self.start_root(|| {
            tracing::info_span!(
                parent: None,
                "task",
                task_id = %task,
                org,
                project,
                agent,
                operation,
                trace_id = %self.trace_id(),
                "gen_ai.operation.name" = "invoke_agent",
                "gen_ai.agent.name" = agent,
                "gen_ai.conversation.id" = %task,
            )
        });
    }

    /// Starts and ends the session's root span `session`, the `invoke_agent`
    /// span whose conversation id is the session id. Called once, when the
    /// session is created, like [`TraceContext::record_root`].
    pub fn record_session_root(&self, session: &SessionId, org: &str, project: &str, agent: &str) {
        self.start_root(|| {
            tracing::info_span!(
                parent: None,
                "session",
                session_id = %session,
                org,
                project,
                agent,
                trace_id = %self.trace_id(),
                "gen_ai.operation.name" = "invoke_agent",
                "gen_ai.agent.name" = agent,
                "gen_ai.conversation.id" = %session,
            )
        });
    }

    /// Starts and ends the root span of one session turn, the task `turn`:
    /// an `invoke_agent` span whose conversation id is the session, linked to
    /// the session's root. Called once, when the turn is first sent.
    pub fn record_turn_root(
        &self,
        session: &SessionId,
        turn: &TaskId,
        org: &str,
        project: &str,
        agent: &str,
    ) {
        let root = self.start_root(|| {
            tracing::info_span!(
                parent: None,
                "turn",
                session_id = %session,
                task_id = %turn,
                org,
                project,
                agent,
                trace_id = %self.trace_id(),
                "gen_ai.operation.name" = "invoke_agent",
                "gen_ai.agent.name" = agent,
                "gen_ai.conversation.id" = %session,
            )
        });
        root.add_link(TraceContext::for_session(session).root);
    }

    /// Starts the root span `make` creates with the derived ids, linked to
    /// the current (requesting) span; it ends when the returned span drops.
    fn start_root(&self, make: impl FnOnce() -> tracing::Span) -> tracing::Span {
        let request = tracing::Span::current()
            .context()
            .span()
            .span_context()
            .clone();
        let root =
            daimyo_telemetry::start_span_with_ids(self.root.trace_id(), self.root.span_id(), make);
        root.add_link(request);
        root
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

    #[test]
    fn a_session_has_its_own_stable_trace() {
        let session = SessionId::new(ulid::Ulid::generate().to_string()).unwrap();
        let first = TraceContext::for_session(&session);
        assert_eq!(first, TraceContext::for_session(&session));
        assert!(daimyo_telemetry::parse_traceparent(&first.traceparent()).is_some());
        let task = TaskId::new(session.as_str().to_owned()).unwrap();
        assert_ne!(
            TraceContext::for_task(&task).trace_id(),
            first.trace_id(),
            "a session and a task with the same id do not share a trace"
        );
    }
}
