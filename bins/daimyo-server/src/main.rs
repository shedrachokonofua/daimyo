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
use std::time::{Duration, Instant};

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
    /// Prove that object storage refuses a second write to an existing key.
    StorageCheck {
        /// Bucket to check.
        #[arg(long)]
        bucket: String,
        /// Image reference that names this command in its result.
        #[arg(long, env = "DAIMYO_SERVER_IMAGE")]
        image: Option<String>,
    },
}

/// How long the last spans get to reach the collector at exit.
const TELEMETRY_FLUSH: Duration = Duration::from_secs(2);
/// How long the runtime waits for blocking threads at exit.
const RUNTIME_STOP: Duration = Duration::from_millis(500);

fn main() -> ExitCode {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts");
    let code = runtime.block_on(run());
    // Dropping the runtime would wait for every blocking thread, however long.
    runtime.shutdown_timeout(RUNTIME_STOP);
    code
}

async fn run() -> ExitCode {
    install_crypto_provider();
    let cli = Cli::parse();
    // One global subscriber (§15.4): JSON logs, plus OTLP span export when
    // `[otel] endpoint` is set, so it is installed once the config is read.
    let shutdown = CancellationToken::new();
    let cancelled_at = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            shutdown.cancelled().await;
            Instant::now()
        }
    });
    let (telemetry, outcome) = match cli.command {
        Command::Crds => (
            daimyo_telemetry::init(SERVICE, None),
            // Generated manifests only; no config is needed.
            wiring::crds_yaml().map(|yaml| print!("{yaml}")),
        ),
        Command::StorageCheck { bucket, image } => match prepare(cli.config, None) {
            Ok((config, _)) => {
                let telemetry = daimyo_telemetry::init(SERVICE, config.otel.endpoint.as_deref());
                (
                    telemetry,
                    storage_check(&config, &bucket, image.as_deref()).await,
                )
            }
            Err(error) => (daimyo_telemetry::init(SERVICE, None), Err(error)),
        },
        Command::Serve { roles, migrate } => match prepare(cli.config, roles) {
            Ok((config, roles)) => {
                let telemetry = daimyo_telemetry::init(SERVICE, config.otel.endpoint.as_deref());
                (telemetry, serve(config, roles, migrate, &shutdown).await)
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
    let flush = tokio::task::spawn_blocking(move || telemetry.shutdown());
    if tokio::time::timeout(TELEMETRY_FLUSH, flush).await.is_err() {
        tracing::warn!("shutdown deadline passed; cut the telemetry flush");
    }
    if shutdown.is_cancelled()
        && let Ok(cancelled_at) = cancelled_at.await
    {
        let elapsed_ms = u64::try_from(cancelled_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        tracing::info!(elapsed_ms, "shutdown complete");
    }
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

/// Runs the storage check with only the endpoint and its secret references.
async fn storage_check(config: &Config, bucket: &str, image: Option<&str>) -> Result<(), Error> {
    let storage = daimyo_archive::StorageConfig {
        endpoint: config.storage.endpoint.clone(),
        access_key_id: config.storage.access_key_id.clone(),
        secret_access_key: config.storage.secret_access_key.clone(),
        region: config.storage.region.clone(),
    };
    let client = daimyo_archive::ObjectStores::new(&storage)
        .for_bucket(bucket)
        .map_err(|_| Error::Usage("object storage configuration failed".to_owned()))?;
    match daimyo_archive::check_create_only(client.as_ref()).await {
        Ok(key) => {
            tracing::info!(key, image, "storage check passed");
            Ok(())
        }
        Err(error) => {
            tracing::error!(step = error.step, error_type = error.error_type, key = %error.key, image, "storage check failed");
            Err(Error::Usage(error.to_string()))
        }
    }
}

/// Starts every selected role and runs them until `shutdown`, which SIGTERM and
/// SIGINT cancel.
///
/// With no role selected (`--roles none`, the Helm migrate Job) it only
/// applies the migrations `--migrate` asks for and returns: NATS, OpenBao and
/// Kubernetes are never contacted, so the Job needs none of their credentials.
async fn serve(
    config: Config,
    roles: Roles,
    migrate: bool,
    shutdown: &CancellationToken,
) -> Result<(), Error> {
    if migrate {
        daimyo_store::Store::migrate(&config.database.owner_url).await?;
        tracing::info!("migrations applied");
    }
    if roles == Roles::default() {
        tracing::info!("no roles selected, exiting");
        return Ok(());
    }

    install_signal_handlers(shutdown.clone());

    wiring::serve(config, roles, shutdown.clone()).await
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The dev config with its owner database at `owner` and NATS at a port
    /// nothing listens on.
    fn config(owner: &str) -> Config {
        let dev = include_str!("../../../deploy/dev/daimyo.toml")
            .replace(
                "ownerUrl = \"postgres://daimyo:daimyo@localhost:5432/daimyo\"",
                &format!("ownerUrl = \"{owner}\""),
            )
            .replace("nats://localhost:4222", "nats://127.0.0.1:1");
        toml::from_str(&format!(
            "{dev}\n[launcher]\nkind = \"fake\"\nsidecarImage = \"sidecar\"\n"
        ))
        .expect("the dev config parses")
    }

    #[tokio::test]
    async fn roles_none_migrates_and_exits_without_touching_nats() {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
            panic!(
                "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
                 `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
            )
        });
        let owner = daimyo_store::create_test_database(&base)
            .await
            .expect("test database");
        let roles = Roles::parse_list("none").expect("none is a role list");
        // NATS is unreachable: a server that went on past the migrations
        // would fail (or hang) connecting to it.
        let shutdown = CancellationToken::new();
        let outcome = tokio::time::timeout(
            Duration::from_secs(60),
            serve(config(&owner), roles, true, &shutdown),
        )
        .await
        .expect("serve returns after migrating");
        assert!(outcome.is_ok(), "{outcome:?}");
    }
}
