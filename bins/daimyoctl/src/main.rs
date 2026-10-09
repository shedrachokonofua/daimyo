//! Daimyo command line client (M1 subset).
//!
//! `daimyoctl` talks to the Daimyo API over HTTP: it authenticates with an
//! OIDC device flow, lists agents, starts runs and follows their events.
#![warn(missing_docs)]

mod client;
mod commands;
mod output;

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde_json::Value;

use client::{Client, ClientConfig, cached_token};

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
}

/// The `agents` subcommands.
#[derive(Debug, Subcommand)]
pub enum AgentsAction {
    /// List the org's agents.
    Ls {
        /// The organization.
        org: String,
    },
    /// Read one agent.
    Get {
        /// The organization.
        org: String,
        /// The agent.
        agent: String,
    },
}

/// The `runs` subcommands.
#[derive(Debug, Subcommand)]
pub enum RunsAction {
    /// List runs.
    Ls {
        /// The organization.
        org: String,
        /// Restrict to a project.
        #[arg(long)]
        project: Option<String>,
        /// Restrict to an agent.
        #[arg(long)]
        agent: Option<String>,
        /// Restrict to a state.
        #[arg(long)]
        state: Option<String>,
        /// Maximum number of rows.
        #[arg(long, default_value = "50")]
        limit: u32,
    },
    /// Read one run.
    Get {
        /// The run id.
        id: String,
    },
    /// Stream a run's events.
    Events {
        /// The run id.
        id: String,
        /// Resume after this sequence.
        #[arg(long)]
        after: Option<i64>,
    },
    /// Cancel a run.
    Cancel {
        /// The run id.
        id: String,
    },
}

/// The `sandbox` subcommands (§14.4).
#[derive(Debug, Subcommand)]
pub enum SandboxAction {
    /// Create a sandbox.
    Create {
        /// The organization owning the sandbox.
        #[arg(long)]
        org: String,
        /// The sandbox class (`shell` or `browser`).
        #[arg(long)]
        class: String,
        /// Time to live, e.g. `30m`, `2h`.
        #[arg(long)]
        ttl: Option<String>,
        /// Labels as `key=value`, repeatable.
        #[arg(long)]
        label: Vec<String>,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// Run a command in a sandbox, streaming stdout/stderr.
    Exec {
        /// The sandbox id.
        id: String,
        /// Working directory relative to `/workspace`.
        #[arg(long)]
        cwd: Option<String>,
        /// Environment variables as `KEY=value`, repeatable.
        #[arg(long)]
        env: Vec<String>,
        /// Timeout in seconds.
        #[arg(long)]
        timeout: Option<u64>,
        /// The command and its arguments, after `--`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// Copy files between the local machine and a sandbox.
    ///
    /// Either side may be `<id>:/workspace/path`; use `--recursive` for
    /// directories (tar streaming over the archive routes).
    Cp {
        /// Copy directories as tar archives.
        #[arg(long)]
        recursive: bool,
        /// Source path or `<id>:/workspace/path`.
        src: String,
        /// Destination path or `<id>:/workspace/path`.
        dst: String,
    },
    /// Delete a sandbox.
    Rm {
        /// The sandbox id.
        id: String,
    },
}

/// The `workflows` subcommands.
#[derive(Debug, Subcommand)]
pub enum WorkflowsAction {
    /// Start a workflow run.
    Start {
        /// `<org>/<project>/<workflow>`.
        target: String,
        /// File holding the workflow input as JSON.
        #[arg(short, long)]
        file: PathBuf,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// Read one workflow run.
    Get {
        /// The workflow run id.
        id: String,
    },
    /// Stream a workflow run's events.
    Events {
        /// The workflow run id.
        id: String,
        /// Resume after this sequence.
        #[arg(long)]
        after: Option<u64>,
    },
    /// Cancel a workflow run.
    Cancel {
        /// The workflow run id.
        id: String,
    },
}

/// The `tasks` subcommands.
#[derive(Debug, Subcommand)]
pub enum TasksAction {
    /// List human tasks.
    Ls {
        /// The organization.
        #[arg(long)]
        org: String,
        /// Restrict to an assignee.
        #[arg(long)]
        assignee: Option<String>,
        /// Restrict to a state.
        #[arg(long)]
        state: Option<String>,
        /// Maximum number of rows.
        #[arg(long, default_value = "50")]
        limit: u32,
    },
    /// Resolve a human task.
    Resolve {
        /// The human task id.
        id: String,
        /// The decision.
        #[arg(long)]
        decision: String,
        /// The values: `@path.json` or inline JSON.
        #[arg(long)]
        values: String,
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
    }
}

/// Keeps [`Value`] referenced so the command modules can share one import.
#[allow(dead_code)]
fn _json() -> Value {
    Value::Null
}
