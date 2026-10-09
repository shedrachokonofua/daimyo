//! Failures the conformance kit can report.

/// Every failure the conformance kit surfaces.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A runtime could not prepare its fake sidecar or start the agent.
    #[error("agent runtime: {0}")]
    Runtime(String),
    /// A `docker` CLI invocation failed.
    #[error("docker: {0}")]
    Docker(String),
    /// The Kubernetes API rejected a call.
    #[error("kubernetes api: {0}")]
    Kubernetes(#[from] kube::Error),
    /// An HTTP request to the agent or the fake services failed.
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    /// A conformance spec document or the bundle staging could not be parsed.
    #[error("conformance spec: {0}")]
    Spec(String),
    /// Local I/O while staging the config bundle failed.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// The runtime cannot execute commands inside the agent.
    #[error("exec unsupported: {0}")]
    ExecUnsupported(String),
}

/// The kit's result alias; override `E` where a precise error applies.
pub type Result<T, E = Error> = std::result::Result<T, E>;
