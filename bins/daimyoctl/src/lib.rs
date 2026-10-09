//! `daimyoctl` shared command implementations, exposed for integration tests.
#![warn(missing_docs)]

pub mod client;
pub mod commands;
pub mod conformance;
pub mod output;

use std::path::PathBuf;

use clap::Subcommand;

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
