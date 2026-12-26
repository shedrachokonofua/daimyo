//! `daimyo-molecule [--config <path>] [--precompile <dir>] [--verify-launch ...]`:
//! serves the molecule runner, precompiles its wasm components into `.cwasm`
//! caches, or runs a loopback cold-launch verification gate.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use daimyo_molecule::api::{App, router};
use daimyo_molecule::config::{DEFAULT_PATH, PATH_ENV, RunnerConfig};
use daimyo_molecule::metrics;
use daimyo_molecule::pool::Pool;
use daimyo_molecule::tool_calls;
use daimyo_molecule::verify::{
    DEFAULT_ORGS, VerifyOptions, parse_orgs, read_component_pin_file, verify_cold_launch,
};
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
    #[arg(long, conflicts_with = "verify_launch")]
    precompile: Option<PathBuf>,
    /// Start a loopback runner and verify a real cold launch (plus a real turn
    /// against a loopback mock model and 409 refusal of a missing digest) for
    /// every requested organization, then exit.
    #[arg(long)]
    verify_launch: bool,
    /// Component directory used with `--verify-launch`.
    #[arg(long, default_value = "/opt/molecule/components")]
    components: PathBuf,
    /// Expected primary component pin (`molecule-agent@sha256:<64 hex>`) for
    /// `--verify-launch`.
    #[arg(long, conflicts_with = "expect_agent_file")]
    expect_agent: Option<String>,
    /// File containing the expected primary component pin for `--verify-launch`.
    #[arg(long)]
    expect_agent_file: Option<PathBuf>,
    /// Comma-separated organizations to exercise under `--verify-launch`.
    #[arg(long, default_value_t = DEFAULT_ORGS.join(","))]
    orgs: String,
    /// Optional base directory for temporary `--verify-launch` run state.
    #[arg(long)]
    runs: Option<PathBuf>,
    /// Optional output path for the `--verify-launch` JSON report.
    #[arg(long)]
    write_report: Option<PathBuf>,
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

    if args.verify_launch {
        let telemetry = daimyo_telemetry::init("daimyo-molecule", None);
        let started = std::time::Instant::now();
        let code = match run_verify_launch(&args).await {
            Ok(report) => {
                tracing::info!(
                    agent_component = %report.agent_component,
                    previous_agent_component = ?report.previous_agent_component,
                    orgs = ?report.orgs,
                    checks = report.checks.len(),
                    verify_ms = started.elapsed().as_millis() as u64,
                    "cold-launch verification passed"
                );
                ExitCode::SUCCESS
            }
            Err(error) => {
                tracing::error!(
                    error = %format!("{error:#}"),
                    "cold-launch verification failed"
                );
                ExitCode::FAILURE
            }
        };
        let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
        return code;
    }

    let endpoint = std::env::var(daimyo_types::contract::env::OTLP_TRACES_ENDPOINT).ok();
    let telemetry = daimyo_telemetry::init_with(
        "daimyo-molecule",
        endpoint.as_deref(),
        tool_calls::layer(tool_calls::REPORT_EVERY),
    );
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

async fn run_verify_launch(args: &Args) -> anyhow::Result<daimyo_molecule::verify::VerifyReport> {
    let expect_agent = match (&args.expect_agent, &args.expect_agent_file) {
        (Some(pin), None) => pin.clone(),
        (None, Some(path)) => read_component_pin_file(path)?,
        (None, None) => read_component_pin_file(
            &args
                .components
                .join("agents")
                .join(daimyo_molecule::verify::PRIMARY_COMPONENT_PIN),
        )?,
        (Some(_), Some(_)) => anyhow::bail!("pass either --expect-agent or --expect-agent-file"),
    };
    let orgs = parse_orgs(&args.orgs)?;
    verify_cold_launch(VerifyOptions {
        components: args.components.clone(),
        expect_agent,
        orgs,
        runs: args.runs.clone(),
        execute_turn: true,
        write_report: args.write_report.clone(),
    })
    .await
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
