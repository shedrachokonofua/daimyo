//! `daimyo-molecule [--config <path>]`: serves the molecule runner.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use daimyo_molecule::api::{App, router};
use daimyo_molecule::config::{DEFAULT_PATH, PATH_ENV, RunnerConfig};
use daimyo_molecule::pool::Pool;

/// The molecule runner.
#[derive(Parser)]
#[command(name = "daimyo-molecule", version, about)]
struct Args {
    /// The runner config file.
    #[arg(long, env = PATH_ENV, default_value = DEFAULT_PATH)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    daimyo_sidecar::install_crypto_provider();
    let endpoint = std::env::var(daimyo_types::contract::env::OTLP_TRACES_ENDPOINT).ok();
    let telemetry = daimyo_telemetry::init("daimyo-molecule", endpoint.as_deref());
    let code = match serve(Args::parse()).await {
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
        "components precompiled"
    );
    tokio::spawn(pool.clone().reap());
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(listen = %config.listen, "runner listening");
    let app = router(App {
        pool,
        token: Arc::from(token),
    });
    // The kubelet stops a pod with SIGTERM; a local run with ctrl-c.
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        })
        .await?;
    Ok(())
}
