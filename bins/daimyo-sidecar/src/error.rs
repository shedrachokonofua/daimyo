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
    /// A grant declares a header name HTTP does not allow.
    #[error("grant header {name} is not a valid header name")]
    HeaderName {
        /// The rejected header name.
        name: String,
    },
    /// A grant's credential is not a valid header value.
    #[error("grant header {name} value is not a valid header value")]
    HeaderValue {
        /// The header the credential would have been sent in.
        name: String,
    },
    /// The extra CA bundle for https upstreams could not be loaded.
    #[error("loading CA bundle {path}: {reason}")]
    CaBundle {
        /// The configured bundle path.
        path: PathBuf,
        /// Why it was rejected.
        reason: String,
    },
    /// A Kubernetes grant's PEM trust bundle could not be loaded.
    #[error("loading Kubernetes CA bundle: {0}")]
    KubernetesCa(String),
    /// The TLS client configuration could not be built.
    #[error("building the TLS client: {0}")]
    Tls(rustls::Error),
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
    /// Packing, uploading, or extracting a workspace snapshot failed.
    #[error("{context}: {source}")]
    Io {
        /// What the sidecar was doing.
        context: String,
        /// The underlying I/O error.
        source: std::io::Error,
    },
    /// The snapshot request body was not `{"url": "..."}`.
    #[error("invalid snapshot request: {0}")]
    SnapshotRequest(String),
    /// The presigned upload or download failed.
    #[error("snapshot transfer failed: {0}")]
    Upload(String),
    /// The workspace archive would exceed the 5 GiB cap (§17).
    #[error("workspace archive exceeds the 5 GiB cap")]
    TooLarge,
    /// Multiple model grants share the loopback model port and at least one uses gateway mode.
    #[error("ambiguous model grants on model proxy port: {0}")]
    AmbiguousModelGrants(String),
    /// A tar entry or link target would leave the restore directory.
    #[error("tar entry {entry} escapes the destination: {source}")]
    PathEscape {
        /// The entry that was rejected.
        entry: String,
        /// Why it was rejected.
        source: std::io::Error,
    },
    /// A `memory-sync` invocation was not valid.
    #[error("invalid memory-sync invocation: {0}")]
    MemoryRequest(String),
    /// An `install-grants` invocation was refused.
    #[error("install-grants: {0}")]
    InstallGrants(String),
    /// A `read-result` or `hold` command-task helper invocation failed.
    #[error("read-result: {0}")]
    ResultCapture(String),
    /// A `tunnel` subcommand invocation failed.
    #[error("tunnel: {0}")]
    Tunnel(String),
    /// The conformance kit's canned call results were not a JSON object.
    #[error("the conformance call results are not a JSON object: {source}")]
    CallResults {
        /// The underlying JSON error.
        source: serde_json::Error,
    },
    /// `daimyo-sidecar conformance` started without one of its canary tokens.
    #[error("conformance mode needs a non-empty {name}")]
    MissingCanary {
        /// The unset environment variable.
        name: &'static str,
    },
}
