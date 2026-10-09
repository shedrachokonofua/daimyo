//! Localhost credential proxy injected into every run pod (§9.2).
//!
//! Reads the run's grants file, binds loopback listeners for readiness and for each
//! granted upstream, and exits 0 on SIGTERM once in-flight requests have drained.
#![warn(missing_docs)]

use std::path::PathBuf;
use std::process::ExitCode;

use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

pub mod config;
pub mod error;
pub mod proxy;
pub mod server;

use config::SidecarConfig;
use error::Error;

#[cfg(test)]
#[path = "bin_tests.rs"]
mod bin_tests;

#[cfg(test)]
#[path = "git_tests.rs"]
mod git_tests;

#[cfg(test)]
mod test_support;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %error, "sidecar failed");
            ExitCode::FAILURE
        }
    }
}

/// Loads grants, installs tracing, and serves until SIGTERM.
async fn run() -> Result<(), Error> {
    init_tracing();
    let config = SidecarConfig::load(grants_arg().as_deref())?;
    tracing::info!(
        run = %config.grants.run,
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
fn grants_arg() -> Option<PathBuf> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("--grants") => args.next().map(PathBuf::from),
        Some(_) => None,
        None => None,
    }
}

/// JSON logs on stderr with method, path, status, bytes, and latency — never header values.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
}
