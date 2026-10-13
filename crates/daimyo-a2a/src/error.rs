//! Failures the A2A client can report.
//!
//! Wire-level JSON-RPC errors stay inside [`A2aError::Rpc`]; transport,
//! framing and contract-mapping failures are separate variants so callers can
//! tell a misbehaving agent from a network problem.

use thiserror::Error;

use crate::protocol::JsonRpcError;

/// Every failure an [`crate::A2aClient`] call can return.
#[derive(Debug, Error)]
pub enum A2aError {
    /// The HTTP request itself failed.
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    /// The server answered with a non-success status.
    #[error("unexpected http status {status}: {body}")]
    Status {
        /// The status code.
        status: u16,
        /// The response body, truncated.
        body: String,
    },
    /// The response was not valid JSON, or not the shape the method returns.
    #[error("invalid response: {0}")]
    Decode(#[from] serde_json::Error),
    /// The server returned a JSON-RPC error object.
    #[error("json-rpc error {code}: {message}")]
    Rpc {
        /// The JSON-RPC error code.
        code: i64,
        /// The JSON-RPC error message.
        message: String,
    },
    /// An SSE stream ended without the terminal event the contract requires.
    #[error("stream ended before a terminal event")]
    Truncated,
    /// The stream's transport failed mid-transfer, or the stream ended
    /// inside an event: the agent may be gone, not merely misbehaving.
    /// Callers treat this as a severed stream (reattach, then `lost` or
    /// resume), never as a skippable malformed event.
    #[error("stream transport failed: {0}")]
    Transport(String),
    /// An SSE event could not be framed or decoded.
    #[error("malformed event: {0}")]
    Malformed(String),
    /// A decoded event does not match the agent contract (§13.4).
    #[error("contract violation: {0}")]
    Contract(String),
}

impl A2aError {
    /// Wraps a JSON-RPC error object.
    pub(crate) fn rpc(error: &JsonRpcError) -> Self {
        Self::Rpc {
            code: error.code,
            message: error.message.clone(),
        }
    }
}
