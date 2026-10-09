//! Daimyo command line client (M1 subset).
//!
//! `daimyoctl` talks to the Daimyo API over HTTP: it authenticates with an
//! OIDC device flow, lists agents, starts runs and follows their events.
#![warn(missing_docs)]

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde_json::Value;

use daimyoctl::client::{Client, ClientConfig, cached_token};
use daimyoctl::{
    AgentsAction, RunsAction, SandboxAction, TasksAction, WorkflowsAction, commands, conformance,
    output,
};

/// The Daimyo command line client.
#[derive(Debug, Parser)]
#[command(name = "daimyoctl", version, about, long_about = None)]
struct Cli {
    /// Base URL of the Daimyo API.
    #[arg(
        long,
        global = true,
        env = "DAIMYO_SERVER",
        default_value = "http://127.0.0.1:8080"
    )]
    server: String,
    /// Bearer token; `DAIMYO_TOKEN` and the cached token are fallbacks.
    #[arg(long, global = true, env = "DAIMYO_TOKEN")]
    token: Option<String>,
    /// Output format: `table` for humans, `json` for scripts.
    #[arg(
        short = 'o',
        long,
        global = true,
        env = "DAIMYO_OUTPUT",
        default_value = "table"
    )]
    output: String,
    /// The subcommand to run.
    #[command(subcommand)]
    command: Command,
}

/// What the CLI was asked to do.
#[derive(Debug, Subcommand)]
enum Command {
    /// Log in through the OIDC device flow and cache the token.
    Login {
        /// The OIDC issuer to authenticate against.
        #[arg(long)]
        issuer: String,
        /// The OIDC client id.
        #[arg(long, default_value = "daimyo")]
        client_id: String,
    },
    /// List or read agents.
    Agents {
        /// `ls` lists every agent; `get <agent>` reads one.
        #[command(subcommand)]
        action: AgentsAction,
    },
    /// Start a run.
    Run {
        /// `<org>/<project>/<agent>.<operation>`.
        target: String,
        /// File holding the operation input as JSON.
        #[arg(short, long)]
        file: PathBuf,
        /// Follow the run's events until it reaches a terminal state.
        #[arg(long)]
        follow: bool,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// Read, follow or cancel runs.
    Runs {
        /// The subcommand.
        #[command(subcommand)]
        action: RunsAction,
    },
    /// Create, use or delete sandboxes (§14.4).
    Sandbox {
        /// The subcommand.
        #[command(subcommand)]
        action: SandboxAction,
    },
    /// Start, read, follow or cancel workflows.
    Workflows {
        /// The subcommand.
        #[command(subcommand)]
        action: WorkflowsAction,
    },
    /// List or resolve human tasks.
    Tasks {
        /// The subcommand.
        #[command(subcommand)]
        action: TasksAction,
    },
    /// Check an agent image against the agent contract (M5).
    Conformance {
        /// The agent image to check.
        image: String,
        /// An Agent CR document (YAML) the card and schemas are read from.
        #[arg(long)]
        agent: Option<PathBuf>,
        /// How the kit starts the image.
        #[arg(long, value_enum, default_value = "docker")]
        runtime: conformance::ConformanceRuntime,
        /// The running agent's base URL (with `--runtime url`).
        #[arg(long)]
        url: Option<String>,
        /// The namespace conformance pods land in (with `--runtime kubernetes`).
        #[arg(long)]
        namespace: Option<String>,
        /// The `runtimeClassName` of conformance pods.
        #[arg(long)]
        runtime_class: Option<String>,
        /// An `imagePullSecret` for the pod, repeatable.
        #[arg(long)]
        pull_secret: Vec<String>,
        /// Post the report as an attestation for `--org`.
        #[arg(long)]
        attest: bool,
        /// The organization the attestation belongs to (with `--attest`).
        #[arg(long)]
        org: Option<String>,
    },
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    install_crypto_provider();
    match run().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

/// Installs the workspace-wide rustls crypto provider (aws-lc-rs) before any
/// TLS client is built (reqwest).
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

/// Runs the selected subcommand.
async fn run() -> anyhow::Result<std::process::ExitCode> {
    let cli = Cli::parse();
    let format = match cli.output.as_str() {
        "json" => output::Format::Json,
        "table" => output::Format::Table,
        other => anyhow::bail!("unknown output format {other:?}; use table or json"),
    };
    let token = match cli.token.clone() {
        Some(token) => Some(token),
        None => cached_token()?,
    };
    let client = Client::new(ClientConfig {
        server: cli.server.clone(),
        token,
    })?;

    match cli.command {
        Command::Login { issuer, client_id } => {
            commands::login(&issuer, &client_id).await?;
            Ok(std::process::ExitCode::SUCCESS)
        }
        Command::Agents { action } => commands::agents(&client, action, format).await,
        Command::Run {
            target,
            file,
            follow,
            idempotency_key,
        } => commands::run(&client, &target, &file, follow, idempotency_key, format).await,
        Command::Runs { action } => commands::runs(&client, action, format).await,
        Command::Sandbox { action } => commands::sandbox(&client, action, format).await,
        Command::Workflows { action } => commands::workflows(&client, action, format).await,
        Command::Tasks { action } => commands::tasks(&client, action, format).await,
        Command::Conformance {
            image,
            agent,
            runtime,
            url,
            namespace,
            runtime_class,
            pull_secret,
            attest,
            org,
        } => {
            conformance::conformance(
                &client,
                &image,
                agent,
                runtime,
                url,
                namespace,
                runtime_class,
                pull_secret,
                format,
                attest,
                &cli.server,
                org,
            )
            .await
        }
    }
}

/// Keeps [`Value`] referenced so the command modules can share one import.
#[allow(dead_code)]
fn _json() -> Value {
    Value::Null
}
