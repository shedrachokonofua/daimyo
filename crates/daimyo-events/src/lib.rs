//! CloudEvents fan-out: transactional outbox publisher, JetStream streams and SSE tailing.
//!
//! [`NatsRouter`] maps each org to its JetStream account (P7). [`ensure_streams`]
//! creates or reconciles the `TASKS`, `WORKFLOWS`, `TRIGGERS` and `AUDIT`
//! streams of §12.2.
//! [`OutboxPublisher`] is the singleton loop (D17) that moves committed outbox
//! rows to JetStream with `Nats-Msg-Id` deduplication (§12.2). [`task_event_stream`]
//! replays a task from PostgreSQL and then tails JetStream (P8, §12.5).
//! [`SessionLogPump`] copies turn events into session logs as they commit, so
//! `daimyo.<org>.sessionlog.<session>` carries each session's log live (§12.2).
#![warn(missing_docs)]

mod error;
mod nats;
mod outbox;
mod session_log;
mod stream;

pub use error::{Error, Result};
pub use nats::{
    DUPLICATE_WINDOW, LIMITS_MAX_AGE, NatsAuth, NatsConfig, NatsConn, NatsRouter, NatsTls,
    StreamPolicy, TRIGGERS_DUPLICATE_WINDOW, TRIGGERS_MAX_AGE, ensure_streams, ensure_streams_with,
};
pub use outbox::{OutboxPublisher, PublishObserver, publish_batch};
pub use session_log::SessionLogPump;
pub use stream::{task_event_stream, workflow_event_stream, workflow_state_is_terminal};
