//! Localhost credential proxy injected into every task pod (§9.2).
//!
//! Reads the task's grants file, binds loopback listeners for readiness and for each
//! granted upstream, and exits 0 on SIGTERM once in-flight requests have drained.
#![warn(missing_docs)]

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use tokio_util::sync::CancellationToken;

use daimyo_sidecar::config::SidecarConfig;
use daimyo_sidecar::error::Error;
use daimyo_sidecar::{
    bootstrap, conformance, inputs, install_crypto_provider, install_grants, journal, measurements,
    memory, result_capture, server, snapshot,
};

fn main() -> ExitCode {
    // `daimyo-sidecar probe` is the exec readiness probe: kubelet httpGet
    // probes target the pod IP, which a loopback-only listener never
    // answers, so readiness is checked from inside the pod instead.
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return probe();
    }
    // `daimyo-sidecar capabilities` lets the launcher confirm before issuing a
    // scoped Git grant that this sidecar image enforces scoped Git writes (§8.6).
    if std::env::args().nth(1).as_deref() == Some("capabilities") {
        println!("scoped-git-writes");
        return ExitCode::SUCCESS;
    }
    // Under a 500m cgroup quota `available_parallelism()` reports 1. Keep at
    // least 2 Tokio worker threads so background journal/memory tasks cannot
    // compete with the proxy LocalSet thread even while driving async S3 I/O.
    let workers = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2)
        .max(2);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .expect("tokio runtime builds");
    runtime.block_on(async_main())
}

async fn async_main() -> ExitCode {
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

/// Dispatches a subcommand, or serves the proxy until SIGTERM.
///
/// `snapshot` and `restore` are one-shot: the engine runs `snapshot` through
/// `pods/exec`, and `restore` is the session init container. `memory-sync` is
/// one-shot too: the engine runs it at task and turn end and before a session
/// snapshot (§11c.3). `read-grants` and `install-grants` are the engine's
/// renewal delivery: it reads the exact grants bytes the proxy enforces,
/// then execs `install-grants --expected-sha256 <hash>` with the new grants
/// file on stdin (never argv), and the command installs it where the running
/// proxy reads it only if those bytes are still current (X5). `inputs --live`
/// forwards a live input list to the guest's loopback HTTP endpoint through exec.
/// `conformance` serves the conformance kit's fake upstreams behind in-memory
/// grants (§13.7). With no subcommand the process is the native sidecar.
async fn run() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("bootstrap") => bootstrap::bootstrap_command(&args[1..]).await,
        Some("snapshot") => snapshot::snapshot_command(&args[1..]).await,
        Some("restore") => snapshot::restore_command(&args[1..]).await,
        Some("restore-journal") => journal::restore_journal_command(&args[1..]).await,
        Some("inputs") => inputs::inputs_command(&args[1..]).await,
        Some("memory-sync") => memory::sync_command(&args[1..]).await,
        Some("read-grants") => install_grants::read_grants_command(&args[1..]).await,
        Some("install-grants") => install_grants::install_grants_command(&args[1..]).await,
        Some("read-result") => result_capture::read_result_command(&args[1..]).await,
        Some("hold") => result_capture::hold_command().await,
        Some("tunnel") => daimyo_sidecar::tunnel::tunnel_command().await,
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
    measurements::while_sampling(
        Path::new("/proc/self"),
        &shutdown,
        server::serve(config, shutdown.clone()),
    )
    .await
}

/// The grants file path: `--grants <path>`, else `DAIMYO_GRANTS_FILE`, else the default.
fn grants_arg(args: &[String]) -> Option<PathBuf> {
    let mut args = args.iter();
    match args.next().map(String::as_str) {
        Some("--grants") => args.next().map(PathBuf::from),
        _ => None,
    }
}
