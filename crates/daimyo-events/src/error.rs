//! Errors returned by the events crate.

use daimyo_store::StoreError;

/// Every failure the events crate can report.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A store query failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Connecting to NATS or managing a JetStream stream failed.
    #[error("nats error: {0}")]
    Nats(#[from] async_nats::Error),
    /// A JetStream consumer could not be created.
    #[error("jetstream consumer error: {0}")]
    Consumer(#[from] async_nats::jetstream::stream::ConsumerError),
    /// A pull consumer failed to deliver messages.
    #[error("jetstream consume error: {0}")]
    Consume(#[from] async_nats::jetstream::consumer::StreamError),
    /// A published message was not acknowledged.
    #[error("jetstream publish error: {0}")]
    Publish(#[from] async_nats::jetstream::context::PublishError),
    /// A message payload was not a CloudEvent.
    #[error("invalid cloud event: {0}")]
    Event(#[from] serde_json::Error),
    /// The credentials file for an org could not be read.
    #[error("reading nats credentials: {0}")]
    Credentials(#[from] std::io::Error),
    /// The password file of an org's NATS user could not be read.
    #[error("reading nats password file {path}: {source}")]
    PasswordFile {
        /// The configured password file.
        path: std::path::PathBuf,
        /// Why reading it failed.
        source: std::io::Error,
    },
    /// The task being tailed does not exist.
    #[error("task {0} not found")]
    TaskNotFound(String),
}

/// The events crate's result alias.
pub type Result<T, E = Error> = std::result::Result<T, E>;
