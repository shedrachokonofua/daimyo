//! Localhost credential proxy injected into every task pod (§9.2).
//!
//! Reads the task's grants file, binds loopback listeners for readiness and for each
//! granted upstream, and exits 0 on SIGTERM once in-flight requests have drained.
#![warn(missing_docs)]

use std::path::PathBuf;
use std::process::ExitCode;

use tokio_util::sync::CancellationToken;

pub mod agents;
pub mod approval;
pub mod archive;
pub mod config;
pub mod conformance;
pub mod decision;
pub mod error;
pub mod grants;
pub mod inputs;
pub mod journal;
pub mod mcp;
pub mod memory;
pub mod policy;
pub mod proxy;
pub mod s3;
pub mod server;
pub mod snapshot;
pub mod tunnel;

use config::SidecarConfig;
use error::Error;

#[cfg(test)]
mod agents_tests;

#[cfg(test)]
#[path = "bin_tests.rs"]
mod bin_tests;

#[cfg(test)]
#[path = "git_tests.rs"]
mod git_tests;

#[cfg(test)]
#[path = "mcp_tests.rs"]
mod mcp_tests;

#[cfg(test)]
#[path = "policy_tests.rs"]
mod policy_tests;

#[cfg(test)]
mod test_support;

#[cfg(test)]
#[path = "journal_tests.rs"]
mod journal_tests;
#[cfg(test)]
#[path = "memory_tests.rs"]
mod memory_tests;
#[cfg(test)]
#[path = "s3_tests.rs"]
mod s3_tests;
#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod snapshot_tests;
#[cfg(test)]
#[path = "tunnel_tests.rs"]
mod tunnel_tests;

#[tokio::main]
async fn main() -> ExitCode {
    // `daimyo-sidecar probe` is the exec readiness probe: kubelet httpGet
    // probes target the pod IP, which a loopback-only listener never
    // answers, so readiness is checked from inside the pod instead.
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return probe();
    }
    install_crypto_provider();
    // JSON logs on stderr, and OTLP span export when the launcher passed an
    // endpoint (§15.4). Never header values.
    let endpoint = std::env::var(daimyo_types::contract::env::OTLP_TRACES_ENDPOINT).ok();
    let telemetry = daimyo_telemetry::init("daimyo-sidecar", endpoint.as_deref());
    let code = match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %error, "sidecar failed");
            ExitCode::FAILURE
        }
    };
    // Flushing blocks on the exporter's last batch.
    let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
    code
}

/// `GET http://127.0.0.1:15000/readyz`: exit 0 on 2xx, 1 otherwise.
fn probe() -> ExitCode {
    use std::io::{Read, Write};
    let addr: std::net::SocketAddr = "127.0.0.1:15000"
        .parse()
        .expect("loopback readiness addr parses");
    let Ok(mut stream) =
        std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_secs(1))
    else {
        return ExitCode::FAILURE;
    };
    if write!(
        stream,
        "GET /readyz HTTP/1.1\r
Host: localhost\r
Connection: close\r
\r
"
    )
    .is_err()
    {
        return ExitCode::FAILURE;
    }
    let mut body = String::new();
    if stream.read_to_string(&mut body).is_err() {
        return ExitCode::FAILURE;
    }
    if body
        .lines()
        .next()
        .is_some_and(|status| status.starts_with("HTTP/1.1 2") || status.starts_with("HTTP/1.0 2"))
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Installs the workspace-wide rustls crypto provider (aws-lc-rs) before any
/// TLS client is built.
///
/// Every TLS dependency unifies on aws-lc-rs via the workspace `Cargo.toml`,
/// but Cargo feature unification is global and fragile: if a future
/// dependency reintroduced a second provider, rustls would panic at the first
/// TLS handshake instead of reporting an error. Installing the default
/// explicitly pins the choice for this process; an `Err` only means another
/// early initializer already installed it.
fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Dispatches a subcommand, or serves the proxy until SIGTERM.
///
/// `snapshot` and `restore` are one-shot: the engine runs `snapshot` through
/// `pods/exec`, and `restore` is the session init container. `memory-sync` is
/// one-shot too: the engine runs it at task and turn end and before a session
/// snapshot (§11c.3). `inputs --live` forwards a live input list to the guest's
/// loopback HTTP endpoint through exec. `conformance` serves the conformance kit's fake
/// upstreams behind in-memory grants (§13.7). With no subcommand the process
/// is the native sidecar.
async fn run() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("snapshot") => snapshot::snapshot_command(&args[1..]).await,
        Some("restore") => snapshot::restore_command(&args[1..]).await,
        Some("restore-journal") => journal::restore_journal_command(&args[1..]).await,
        Some("inputs") => inputs::inputs_command(&args[1..]).await,
        Some("memory-sync") => memory::sync_command(&args[1..]).await,
        Some("conformance") => serve(conformance::from_env().await?).await,
        _ => serve(SidecarConfig::load(grants_arg(&args).as_deref())?).await,
    }
}

/// Serves `config` until SIGTERM.
async fn serve(config: SidecarConfig) -> Result<(), Error> {
    tracing::info!(
        workload = %config.grants.workload,
        workload_kind = %config.grants.workload.kind(),
        proxies = config.routes().count(),
        "sidecar starting"
    );

    let shutdown = CancellationToken::new();
    let signal_shutdown = shutdown.clone();
    tokio::spawn(async move {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
                tracing::info!("received SIGTERM");
                signal_shutdown.cancel();
            }
            Err(error) => {
                tracing::error!(%error, "could not install the SIGTERM handler");
                signal_shutdown.cancel();
            }
        }
    });

    server::serve(config, shutdown).await
}

/// The grants file path: `--grants <path>`, else `DAIMYO_GRANTS_FILE`, else the default.
fn grants_arg(args: &[String]) -> Option<PathBuf> {
    let mut args = args.iter();
    match args.next().map(String::as_str) {
        Some("--grants") => args.next().map(PathBuf::from),
        _ => None,
    }
}
