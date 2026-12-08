//! `daimyo-molecule [--config <path>] [--precompile <dir>]`: serves the
//! molecule runner or precompiles its wasm components into `.cwasm` caches.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use daimyo_molecule::api::{App, router};
use daimyo_molecule::config::{DEFAULT_PATH, PATH_ENV, RunnerConfig};
use daimyo_molecule::metrics;
use daimyo_molecule::pool::Pool;
use tokio::sync::watch;

/// The molecule runner.
#[derive(Parser)]
#[command(name = "daimyo-molecule", version, about)]
struct Args {
    /// The runner config file.
    #[arg(long, env = PATH_ENV, default_value = DEFAULT_PATH)]
    config: PathBuf,
    /// Precompile every command and agent `.wasm` under this directory into
    /// `.cwasm` cache files using the runner's exact wasmtime config and exit.
    #[arg(long)]
    precompile: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    daimyo_sidecar::install_crypto_provider();
    let args = Args::parse();
    if let Some(dir) = args.precompile {
        let telemetry = daimyo_telemetry::init("daimyo-molecule", None);
        let started = std::time::Instant::now();
        let code = match tokio::task::block_in_place(|| Pool::precompile_components(&dir)) {
            Ok(summary) => {
                tracing::info!(
                    dir = %dir.display(),
                    commands = summary.commands,
                    agents = summary.agents,
                    precompile_ms = started.elapsed().as_millis() as u64,
                    "components precompiled to .cwasm"
                );
                ExitCode::SUCCESS
            }
            Err(error) => {
                tracing::error!(
                    dir = %dir.display(),
                    error = %format!("{error:#}"),
                    "component precompilation failed"
                );
                ExitCode::FAILURE
            }
        };
        let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
        return code;
    }

    let endpoint = std::env::var(daimyo_types::contract::env::OTLP_TRACES_ENDPOINT).ok();
    let telemetry = daimyo_telemetry::init("daimyo-molecule", endpoint.as_deref());
    let code = match serve(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %format!("{error:#}"), "the runner failed");
            ExitCode::FAILURE
        }
    };
    let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
    code
}

async fn serve(args: Args) -> anyhow::Result<()> {
    let config = RunnerConfig::load(&args.config)?;
    let token = config.token()?;
    let loading = std::time::Instant::now();
    let pool = Arc::new(tokio::task::block_in_place(|| Pool::load(&config))?);
    tracing::info!(
        boot = %pool.boot_id,
        agents = ?pool.agent_digests(),
        load_ms = loading.elapsed().as_millis() as u64,
        "components ready"
    );
    tokio::spawn(pool.clone().reap());

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let metrics_task = if let Some(metrics_addr) = config.metrics_addr {
        let metrics_listener = tokio::net::TcpListener::bind(metrics_addr).await?;
        tracing::info!(listen = %metrics_addr, "metrics listening");
        let metrics_app = metrics::router(Arc::clone(pool.metrics()));
        let mut rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let result = axum::serve(metrics_listener, metrics_app)
                .with_graceful_shutdown(async move {
                    let _ = rx.wait_for(|done| *done).await;
                })
                .await;
            if let Err(error) = result {
                tracing::warn!(%error, "metrics server exited with error");
            }
        }))
    } else {
        None
    };

    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(listen = %config.listen, "runner listening");
    let app = router(App {
        pool: Arc::clone(&pool),
        token: Arc::from(token),
    });

    // The kubelet stops a pod with SIGTERM; a local run with ctrl-c.
    // On signal, immediately flip `/readyz` -> 503 and reject new runs while
    // keeping the HTTP server alive so in-flight turns & DELETEs finish and
    // idle journals flush before closing the listener.
    let drain_pool = Arc::clone(&pool);
    let drain_timeout = Duration::from_secs(config.drain_timeout_secs);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let drain_task = tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {
                tracing::info!("received SIGTERM; starting graceful drain");
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("received SIGINT; starting graceful drain");
            }
        }
        drain_pool.begin_drain();
        drain_pool.drain(drain_timeout).await;
        let _ = shutdown_tx.send(true);
    });

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.wait_for(|done| *done).await;
        })
        .await?;
    drain_task.abort();
    if let Some(task) = metrics_task {
        let _ = task.await;
    }
    Ok(())
}
