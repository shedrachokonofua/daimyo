//! Errors the sidecar reports while loading grants or serving proxies.

use std::path::PathBuf;

/// A failure to start or serve the sidecar.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The grants file could not be read.
    #[error("reading grants file {path}: {source}")]
    ReadGrants {
        /// Path that failed to open.
        path: PathBuf,
        /// The underlying I/O error.
        source: std::io::Error,
    },
    /// The grants file was not a valid `GrantsFile`.
    #[error("parsing grants file {path}: {source}")]
    ParseGrants {
        /// Path that failed to parse.
        path: PathBuf,
        /// The underlying JSON error.
        source: serde_json::Error,
    },
    /// A grant's upstream is not an absolute `http` URL.
    #[error("grant {name} upstream {upstream} is not an absolute http URL")]
    Upstream {
        /// Grant name from the grants file.
        name: String,
        /// The rejected upstream URL.
        upstream: String,
    },
    /// A listener address is not a loopback address.
    #[error("refusing to bind {addr}: sidecar listeners are loopback-only")]
    NonLoopback {
        /// The rejected address.
        addr: std::net::SocketAddr,
    },
    /// Binding a listener failed.
    #[error("binding {addr}: {source}")]
    Bind {
        /// The address that failed to bind.
        addr: std::net::SocketAddr,
        /// The underlying I/O error.
        source: std::io::Error,
    },
}
