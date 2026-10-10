//! Daimyo control-plane server: composes the API, engine and controller roles.
//!
//! `daimyo-server serve` starts the selected roles and shuts them down
//! gracefully on SIGTERM; `daimyo-server crds` prints the CRDs generated from
//! `daimyo-types` for installation into a cluster.
#![warn(missing_docs)]

mod config;
mod wiring;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tokio_util::sync::CancellationToken;

use config::{Config, Roles};

/// The `service.name` the server's spans are exported under.
const SERVICE: &str = "daimyo-server";

/// The Daimyo control-plane server.
#[derive(Debug, Parser)]
#[command(name = "daimyo-server", version, about, long_about = None)]
struct Cli {
    /// Path to the configuration file; `DAIMYO_CONFIG_FILE` is the fallback.
    #[arg(long, global = true, env = "DAIMYO_CONFIG_FILE")]
    config: Option<PathBuf>,
    /// The subcommand to run.
    #[command(subcommand)]
    command: Command,
}

/// What the server was asked to do.
#[derive(Debug, Subcommand)]
enum Command {
    /// Run the selected roles until SIGTERM.
    Serve {
        /// Comma-separated roles: `api`, `engine`, `controller`, `outbox`.
        #[arg(long, value_delimiter = ',')]
        roles: Option<Vec<String>>,
        /// Apply pending migrations before starting.
        #[arg(long)]
        migrate: bool,
    },
    /// Print every Daimyo CRD as YAML.
    Crds,
}

#[tokio::main]
async fn main() -> ExitCode {
    install_crypto_provider();
    let cli = Cli::parse();
    // One global subscriber (§15.4): JSON logs, plus OTLP span export when
    // `[otel] endpoint` is set, so it is installed once the config is read.
    let (telemetry, outcome) = match cli.command {
        Command::Crds => (
            daimyo_telemetry::init(SERVICE, None),
            // Generated manifests only; no config is needed.
            wiring::crds_yaml().map(|yaml| print!("{yaml}")),
        ),
        Command::Serve { roles, migrate } => match prepare(cli.config, roles) {
            Ok((config, roles)) => {
                let telemetry = daimyo_telemetry::init(SERVICE, config.otel.endpoint.as_deref());
                (telemetry, serve(config, roles, migrate).await)
            }
            Err(error) => (daimyo_telemetry::init(SERVICE, None), Err(error)),
        },
    };
    let code = match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %error, "daimyo-server failed");
            ExitCode::FAILURE
        }
    };
    // Flushing blocks on the exporter's last batch.
    let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
    code
}

/// Installs the workspace-wide rustls crypto provider (aws-lc-rs) before any
/// TLS client is built (kube, reqwest, NATS).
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

/// Loads the configuration and resolves the roles `serve` starts.
fn prepare(
    config_path: Option<PathBuf>,
    roles: Option<Vec<String>>,
) -> Result<(Config, Roles), Error> {
    let config_path = config_path.ok_or(Error::Usage(
        "--config or DAIMYO_CONFIG_FILE is required".to_owned(),
    ))?;
    let config = Config::load(&config_path)?;
    let roles = match roles {
        Some(list) => Roles::parse_list(&list.join(",")).map_err(Error::Usage)?,
        None => config.roles(),
    };
    Ok((config, roles))
}

/// Starts every selected role and waits for SIGTERM.
async fn serve(config: Config, roles: Roles, migrate: bool) -> Result<(), Error> {
    if migrate {
        daimyo_store::Store::migrate(&config.database.owner_url).await?;
        tracing::info!("migrations applied");
    }

    let shutdown = CancellationToken::new();
    install_signal_handlers(shutdown.clone());

    wiring::serve(config, roles, shutdown).await
}

/// Cancels `shutdown` on the first SIGTERM or SIGINT.
fn install_signal_handlers(shutdown: CancellationToken) {
    tokio::spawn(async move {
        let terminate = async {
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("SIGTERM handler installs")
                .recv()
                .await;
        };
        let interrupt = async {
            tokio::signal::ctrl_c()
                .await
                .expect("SIGINT handler installs");
        };
        tokio::select! {
            () = terminate => tracing::info!("received SIGTERM"),
            () = interrupt => tracing::info!("received SIGINT"),
        }
        shutdown.cancel();
    });
}


/// Every failure the server can report at startup.
#[derive(Debug, thiserror::Error)]
enum Error {
    /// The command line or the environment was incomplete.
    #[error("{0}")]
    Usage(String),
    /// The configuration file could not be read or parsed.
    #[error(transparent)]
    Config(#[from] config::ConfigError),
    /// A store call failed.
    #[error(transparent)]
    Store(#[from] daimyo_store::StoreError),
    /// A broker call failed.
    #[error(transparent)]
    Broker(#[from] daimyo_broker::BrokerError),
    /// An identity call failed.
    #[error(transparent)]
    Identity(#[from] daimyo_identity::IssueError),
    /// The controller failed.
    #[error(transparent)]
    Controller(#[from] daimyo_config::ControllerError),
    /// NATS, JetStream or an HTTP client was unavailable.
    #[error("messaging error: {0}")]
    Messaging(String),
    /// The signer could not be built.
    #[error(transparent)]
    Signer(#[from] daimyo_identity::SignerError),
    /// A CRD could not be serialized.
    #[error("crd serialization failed: {0}")]
    Yaml(#[source] serde_yaml::Error),
    /// The listener could not be bound.
    #[error("could not bind {addr}: {source}")]
    Listen {
        /// The address that was attempted.
        addr: String,
        /// The underlying I/O error.
        source: std::io::Error,
    },
    /// A role's task panicked outside supervision (an API listener).
    #[error("a role panicked: {0}")]
    Panicked(String),
}
