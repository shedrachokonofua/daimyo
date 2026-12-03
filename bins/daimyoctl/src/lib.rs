//! `daimyoctl` shared command implementations, exposed for integration tests.
#![warn(missing_docs)]

pub mod client;
pub mod commands;
pub mod conformance;
pub mod eval;
pub mod output;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

/// The Daimyo command line client.
#[derive(Debug, Parser)]
#[command(name = "daimyoctl", version, about, long_about = None)]
pub struct Cli {
    /// Base URL of the Daimyo API.
    #[arg(
        long,
        global = true,
        env = "DAIMYO_SERVER",
        default_value = "http://127.0.0.1:8080"
    )]
    pub server: String,
    /// Bearer token; `DAIMYO_TOKEN` and the cached token are fallbacks.
    #[arg(long, global = true, env = "DAIMYO_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    /// The organization commands default to; every command needing an org
    /// accepts its own `--org` to override this.
    #[arg(long, global = true, env = "DAIMYO_ORG")]
    pub org: Option<String>,
    /// Output format: `table` for humans, `json` for scripts.
    #[arg(
        short = 'o',
        long,
        global = true,
        env = "DAIMYO_OUTPUT",
        default_value = "table"
    )]
    pub output: String,
    /// The subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// What the CLI was asked to do.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Log in through the OIDC device flow and cache access and refresh tokens.
    Login {
        /// The OIDC issuer to authenticate against.
        #[arg(long)]
        issuer: String,
        /// The OIDC client id.
        #[arg(long, default_value = "daimyo")]
        client_id: String,
    },
    /// List, read, apply or delete agents.
    Agents {
        /// The subcommand.
        #[command(subcommand)]
        action: AgentsAction,
    },
    /// Create projects.
    Projects {
        /// The subcommand.
        #[command(subcommand)]
        action: ProjectsAction,
    },
    /// Start a task.
    Run {
        /// `<org>/<project>/<agent>.<operation>`.
        target: String,
        /// File holding the operation input as JSON.
        #[arg(short, long)]
        file: PathBuf,
        /// Follow the task's events until it reaches a terminal state.
        #[arg(long)]
        follow: bool,
        /// Endpoint to resolve the revision from; absent means `stable`.
        #[arg(long)]
        endpoint: Option<String>,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
        /// Grade the result against this rubric file and iterate on the
        /// feedback (§6.4).
        #[arg(long)]
        rubric: Option<PathBuf>,
        /// The grader, `<agent>.<operation>` or
        /// `<project>/<agent>.<operation>`; absent means the org's
        /// built-in grader.
        #[arg(long, requires = "rubric")]
        grader: Option<String>,
        /// Attempts the agent gets for the outcome, 1–10 (default 3).
        #[arg(long, requires = "rubric")]
        max_iterations: Option<u32>,
    },
    /// Hold a conversation with a session-enabled agent (§14.4).
    Chat {
        /// `<org>/<project>/<agent>.<operation>`.
        target: String,
        /// Continue an existing session instead of creating one. It is left
        /// open at end of input; only `/close` closes it.
        #[arg(long)]
        session: Option<String>,
        /// Idle time for a new session, e.g. `10m`.
        #[arg(long)]
        idle_ttl: Option<String>,
        /// Lifetime of a new session, e.g. `7d`.
        #[arg(long)]
        max_lifetime: Option<String>,
        /// The input property each line fills; by default the operation's
        /// single required string property, else `prompt`, else `text`.
        #[arg(long)]
        field: Option<String>,
    },
    /// List, read, close or upgrade sessions.
    Sessions {
        /// The subcommand.
        #[command(subcommand)]
        action: SessionsAction,
    },
    /// Read, follow or cancel tasks.
    Tasks {
        /// The subcommand.
        #[command(subcommand)]
        action: TasksAction,
    },
    /// Create, use or delete sandboxes (§14.4).
    Sandbox {
        /// The subcommand.
        #[command(subcommand)]
        action: SandboxAction,
    },
    /// Start, read, follow, cancel, apply or delete workflows.
    Workflows {
        /// The subcommand.
        #[command(subcommand)]
        action: WorkflowsAction,
    },
    /// Apply, publish or delete API-managed ConfigBundles.
    Bundles {
        /// The subcommand.
        #[command(subcommand)]
        action: BundlesAction,
    },
    /// List or resolve approvals.
    Approvals {
        /// The subcommand.
        #[command(subcommand)]
        action: ApprovalsAction,
    },
    /// Compare per-fingerprint evaluation scores (M5 F6).
    Eval {
        /// The subcommand.
        #[command(subcommand)]
        action: EvalAction,
    },
    /// Manage, list, pause, resume or run schedules (section 12.6).
    Schedules {
        /// The subcommand.
        #[command(subcommand)]
        action: SchedulesAction,
    },
    /// List, upload, download or delete org files (section 11c.2).
    Files {
        /// The subcommand.
        #[command(subcommand)]
        action: FilesAction,
    },
    /// Read, write, restore or dream store memory (section 11c.3).
    Memory {
        /// The subcommand.
        #[command(subcommand)]
        action: MemoryAction,
    },
    /// Verify the org audit hash chain (section 15.2).
    Audit {
        /// The subcommand.
        #[command(subcommand)]
        action: AuditAction,
    },
    /// Revoke conformance attestations (M5, campaign 2 I-D3).
    Attestations {
        /// The subcommand.
        #[command(subcommand)]
        action: AttestationsAction,
    },
    /// Check an agent image against the agent contract (M5).
    Conformance {
        /// The agent image to check.
        image: String,
        /// A conformance spec file or an Agent CR document (YAML or JSON) the
        /// operations, schemas and inputs are read from. A spec file lists
        /// `operations[]` with `name`, `inputSchema`, `outputSchema` and the
        /// optional `sampleInput` and `cancelInput`, plus an optional
        /// `configBundle`; a document with `kind` is read as an Agent CR.
        #[arg(long)]
        agent: Option<PathBuf>,
        /// The sample input of an operation, `<operation>=<json>`, repeatable.
        #[arg(long, value_name = "OPERATION=JSON")]
        sample_input: Vec<String>,
        /// The long-running (cancel) input of an operation,
        /// `<operation>=<json>`, repeatable.
        #[arg(long, value_name = "OPERATION=JSON")]
        cancel_input: Vec<String>,
        /// The result a child call of the agent answers with,
        /// `<agent>.<operation>=<json>`, repeatable. Without one, a callee whose
        /// output schema the spec gives is answered with a sample of it; any
        /// other call is refused, and a failed check names this flag.
        #[arg(long, value_name = "AGENT.OPERATION=JSON")]
        call_result: Vec<String>,
        /// How the kit starts the image.
        #[arg(long, value_enum, default_value = "docker")]
        runtime: conformance::ConformanceRuntime,
        /// The running agent's base URL (with `--runtime url`).
        #[arg(long)]
        url: Option<String>,
        /// The namespace conformance pods land in (with `--runtime kubernetes`).
        /// Run the kit in-cluster from the org's `<org>-tasks` namespace: the
        /// chart admits the kit's ingress to the agent pods only there, and
        /// the kit pod must carry `daimyo.shdr.ch/conformance-kit: "true"`
        /// (`docs/ops/conformance-kit.md`).
        #[arg(long)]
        namespace: Option<String>,
        /// The `runtimeClassName` of conformance pods (default `kata`).
        /// Run inside the cluster, the kit dials the pod IP; outside it, the
        /// kit port-forwards, which a Kata pod may refuse (`connection
        /// refused`: the agent listens inside the guest VM). There, name a
        /// runc class, or pass `""` for the cluster's default runtime.
        #[arg(long)]
        runtime_class: Option<String>,
        /// An `imagePullSecret` for the pod, repeatable.
        #[arg(long)]
        pull_secret: Vec<String>,
        /// The daimyo-sidecar image conformance pods run as
        /// `daimyo-sidecar conformance` (with `--runtime kubernetes`);
        /// defaults to the image matching this build.
        #[arg(long, default_value_t = daimyo_conformance::default_sidecar_image())]
        sidecar_image: String,
        /// Post the report as an attestation for `--org`.
        #[arg(long)]
        attest: bool,
        /// The organization the attestation belongs to (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
    },
}

/// Resolves an org-requiring command's `--org` against the global `--org`.
///
/// Every org-scoped command names its org explicitly (embedded in the target,
/// or a command `--org`); the global `--org` is the fallback when a command
/// does not name one. An absent org is a usage error, not a guess.
pub fn resolve_org(command: Option<String>, global: Option<&str>) -> Result<String> {
    command
        .or_else(|| global.map(str::to_owned))
        .context("the command needs an org: pass --org or set DAIMYO_ORG")
}

/// The `attestations` subcommands.
#[derive(Debug, Subcommand)]
pub enum AttestationsAction {
    /// Revoke a conformance attestation. The revision it gated stops being
    /// ready with reason `AttestationRevoked` unless another passing
    /// attestation for its image digest and contract stands.
    Revoke {
        /// The attestation id.
        id: String,
        /// The organization (defaults to the global `--org`).
        #[arg(long)]
        org: Option<String>,
        /// Why the attestation is revoked; recorded on the attestation and in
        /// the audit trail.
        #[arg(long)]
        reason: String,
    },
}

/// The `audit` subcommands.
#[derive(Debug, Subcommand)]
pub enum AuditAction {
    /// Verify the org's whole audit chain; exits non-zero when it is broken.
    Verify {
        /// The organization (defaults to the global `--org`).
        org: Option<String>,
    },
}

/// The `agents` subcommands.
#[derive(Debug, Subcommand)]
pub enum AgentsAction {
    /// List the org's agents.
    Ls {
        /// The organization (defaults to the global `--org`).
        #[arg(long)]
        org: Option<String>,
    },
    /// Read one agent.
    Get {
        /// The organization (defaults to the global `--org`).
        #[arg(long)]
        org: Option<String>,
        /// The agent.
        agent: String,
    },
    /// Apply an Agent manifest or spec through the API (accepted asynchronously).
    Apply {
        /// The agent name; defaults to the manifest's metadata.name.
        agent: Option<String>,
        /// Agent manifest or spec in YAML or JSON.
        #[arg(short, long)]
        file: PathBuf,
        /// The project; defaults to spec.project.
        #[arg(long)]
        project: Option<String>,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
    /// Delete an API-managed agent (accepted asynchronously).
    Delete {
        /// The agent name.
        agent: String,
        /// The project the agent belongs to.
        #[arg(long)]
        project: String,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
}

/// The `projects` subcommands.
#[derive(Debug, Subcommand)]
pub enum ProjectsAction {
    /// Create an API-managed project (accepted asynchronously).
    Create {
        /// The project name.
        name: String,
        /// What the project is for.
        #[arg(long)]
        description: Option<String>,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
}

/// The `eval` subcommands (M5 F6: offline evaluation).
#[derive(Debug, Subcommand)]
pub enum EvalAction {
    /// Compare the per-fingerprint mean scores of an evaluation workflow run.
    Compare {
        /// The evaluation workflow run id.
        id: String,
    },
}

/// The `tasks` subcommands.
#[derive(Debug, Subcommand)]
pub enum TasksAction {
    /// List tasks.
    Ls {
        /// The organization (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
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
    /// Read one task.
    Get {
        /// The task id.
        id: String,
    },
    /// Stream a task's events.
    Events {
        /// The task id.
        id: String,
        /// Resume after this sequence.
        #[arg(long)]
        after: Option<i64>,
    },
    /// Cancel a task.
    Cancel {
        /// The task id.
        id: String,
    },
}

/// The `sessions` subcommands (§14.4).
#[derive(Debug, Subcommand)]
pub enum SessionsAction {
    /// List sessions.
    Ls {
        /// The organization (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
        /// Restrict to an agent.
        #[arg(long)]
        agent: Option<String>,
        /// Restrict to a state.
        #[arg(long)]
        state: Option<String>,
        /// Restrict to sessions forked from this one (§11a.7).
        #[arg(long)]
        forked_from: Option<String>,
        /// Maximum number of rows.
        #[arg(long, default_value = "50")]
        limit: u32,
    },
    /// Read one session.
    Get {
        /// The session id.
        id: String,
    },
    /// Close a session.
    Close {
        /// The session id.
        id: String,
    },
    /// Move a session to its endpoint's current revision (§11a.1).
    Upgrade {
        /// The session id.
        id: String,
    },
    /// Fork a session into a new one at a turn (§8.7).
    Fork {
        /// The session id.
        id: String,
        /// The parent turn the fork ends at; the last queued turn when absent.
        #[arg(long)]
        at_turn: Option<u32>,
        /// JSON input queued as the fork's first turn (§11a.7).
        #[arg(long)]
        message: Option<String>,
    },
    /// Rewind a session so a turn is its last active one (§11a.7).
    Rewind {
        /// The session id.
        id: String,
        /// The turn that becomes the last active one; 0 is before the first.
        #[arg(long)]
        to_turn: u32,
        /// `both` (default) restores the workspace; `conversation` cuts
        /// only the transcript.
        #[arg(long, default_value = "both")]
        restore: String,
        /// JSON input queued as the next turn.
        #[arg(long)]
        message: Option<String>,
    },
}

/// The `sandbox` subcommands (§14.4).
#[derive(Debug, Subcommand)]
pub enum SandboxAction {
    /// Create a sandbox.
    Create {
        /// The organization owning the sandbox (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
        /// The sandbox class (`shell` or `browser`).
        #[arg(long)]
        class: String,
        /// The image to run (`<repository>@sha256:<64 hex>`); required for a
        /// class with `imageRepository`, refused for a fixed-image class.
        #[arg(long)]
        image: Option<String>,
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
    /// Follow a workflow run until it ends (§11.5).
    Watch {
        /// The workflow run id.
        id: String,
    },
    /// Run an ad-hoc script (§11.5).
    Run {
        /// `<org>/<project>`.
        target: String,
        /// The script source file.
        #[arg(long)]
        source: PathBuf,
        /// `typescript` (default) or `python`.
        #[arg(long)]
        language: Option<String>,
        /// Workflow name; generated when absent.
        #[arg(long)]
        name: Option<String>,
        /// File holding the input as JSON.
        #[arg(short, long)]
        file: Option<PathBuf>,
    },
    /// Save a run's script as a named workflow (§11.5).
    Save {
        /// `<org>/<project>`.
        target: String,
        /// The workflow run whose script is saved.
        run: String,
        /// The workflow name to store it as.
        name: String,
    },
    /// Apply a Workflow manifest or spec through the API (accepted asynchronously).
    Apply {
        /// The workflow name; defaults to the manifest's metadata.name.
        workflow: Option<String>,
        /// Workflow manifest or spec in YAML or JSON.
        #[arg(short, long)]
        file: PathBuf,
        /// The project; defaults to spec.project.
        #[arg(long)]
        project: Option<String>,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
    /// Delete an API-managed workflow (accepted asynchronously).
    Delete {
        /// The workflow name.
        workflow: String,
        /// The project the workflow belongs to.
        #[arg(long)]
        project: String,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
}

/// The `bundles` subcommands.
#[derive(Debug, Subcommand)]
pub enum BundlesAction {
    /// Apply a ConfigBundle manifest, full spec (`versions`), or publish body (`contents`) through the API.
    Apply {
        /// The bundle name; defaults to the manifest's metadata.name.
        bundle: Option<String>,
        /// ConfigBundle manifest or spec in YAML or JSON.
        #[arg(short, long)]
        file: PathBuf,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
    /// Walk a local directory into `{ files: { ... } }` and idempotently publish the next ConfigBundle version.
    Publish {
        /// The ConfigBundle name.
        #[arg(long)]
        name: String,
        /// Local directory to walk recursively (all files must be valid UTF-8).
        #[arg(long)]
        from_dir: PathBuf,
        /// Optional key prefix prepended to every relative path (e.g. `skills`).
        #[arg(long)]
        prefix: Option<String>,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
    /// Delete an API-managed ConfigBundle (accepted asynchronously).
    Delete {
        /// The bundle name.
        bundle: String,
        /// The organization (defaults to the global --org).
        #[arg(long)]
        org: Option<String>,
    },
}

/// The `schedules` subcommands.
#[derive(Debug, Subcommand)]
pub enum SchedulesAction {
    /// Create or replace an API-managed standalone schedule from JSON.
    Put {
        /// The schedule name.
        name: String,
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// The target project.
        #[arg(long)]
        project: String,
        /// A JSON resource spec (not a Kubernetes CR).
        #[arg(long)]
        file: PathBuf,
    },
    /// Merge a JSON patch into an API-managed standalone schedule.
    Patch {
        /// The schedule name.
        name: String,
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// The target project.
        #[arg(long)]
        project: String,
        /// An RFC 7396 JSON merge patch object.
        #[arg(long)]
        file: PathBuf,
    },
    /// Delete an API-managed standalone schedule.
    Delete {
        /// The schedule name.
        name: String,
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// The target project.
        #[arg(long)]
        project: String,
    },
    /// List the org schedules.
    Ls {
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
    },
    /// Read one schedule.
    Get {
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// agent or workflow.
        #[arg(long)]
        kind: String,
        /// The agent or workflow the schedule belongs to.
        #[arg(long)]
        owner: String,
        /// The schedule name.
        name: String,
    },
    /// Stop a schedule firing.
    Pause {
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// agent or workflow.
        #[arg(long)]
        kind: String,
        /// The agent or workflow the schedule belongs to.
        #[arg(long)]
        owner: String,
        /// The schedule name.
        name: String,
    },
    /// Let a paused schedule fire again.
    Resume {
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// agent or workflow.
        #[arg(long)]
        kind: String,
        /// The agent or workflow the schedule belongs to.
        #[arg(long)]
        owner: String,
        /// The schedule name.
        name: String,
    },
    /// Start one run now, outside the slot sequence.
    RunNow {
        /// The organization (defaults to --org).
        #[arg(long)]
        org: Option<String>,
        /// agent or workflow.
        #[arg(long)]
        kind: String,
        /// The agent or workflow the schedule belongs to.
        #[arg(long)]
        owner: String,
        /// The schedule name.
        name: String,
    },
}

/// The approvals subcommands.
#[derive(Debug, Subcommand)]
pub enum ApprovalsAction {
    /// List approvals.
    Ls {
        /// The organization (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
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
    /// Resolve an approval.
    Resolve {
        /// The approval id.
        id: String,
        /// The decision.
        #[arg(long)]
        decision: String,
        /// The values: `@path.json` or inline JSON. A tool approval takes none.
        #[arg(long)]
        values: Option<String>,
        /// The note a tool approval's `deny` returns to the agent (§9.4).
        #[arg(long)]
        note: Option<String>,
    },
}

/// What `daimyoctl files` does (section 11c.2).
///
/// Uploads and downloads go straight to the bucket through the presigned URL
/// the API returns; the API itself never proxies file bytes.
#[derive(Debug, Subcommand)]
pub enum FilesAction {
    /// List the files under a prefix the caller may read.
    Ls {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// Only keys starting with this prefix.
        #[arg(long, default_value = "")]
        prefix: String,
        /// How many rows to return.
        #[arg(long, default_value = "100")]
        limit: i64,
        /// Resume from this cursor.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Upload a local file.
    Put {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The object key; defaults to `users/<caller>/<ulid>`.
        #[arg(long)]
        key: Option<String>,
        /// The project the file belongs to.
        #[arg(long)]
        project: Option<String>,
        /// The content type recorded with the file.
        #[arg(long)]
        content_type: Option<String>,
        /// The local file to upload.
        path: String,
    },
    /// Download a file the caller may read.
    Get {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// Where to write it; stdout when omitted.
        #[arg(long)]
        out: Option<String>,
        /// The object key.
        key: String,
    },
    /// Delete a file the caller may delete.
    Rm {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The object key.
        key: String,
    },
}

/// What `daimyoctl memory` does (section 11c.3).
///
/// A memory store is a named, versioned directory of text documents; every
/// write records a version and `restore` records an old body as the new
/// current version.
#[derive(Debug, Subcommand)]
pub enum MemoryAction {
    /// List a store's documents, folded to `--depth` when given.
    Ls {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The store name.
        store: String,
        /// Only paths under this prefix.
        #[arg(long)]
        path: Option<String>,
        /// Fold deeper paths into their directory at this many segments.
        #[arg(long)]
        depth: Option<u32>,
        /// How many rows to return.
        #[arg(long, default_value = "100")]
        limit: i64,
        /// Resume from this cursor.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Read one document to stdout.
    Cat {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The store name.
        store: String,
        /// The document path.
        path: String,
        /// Read this version instead of the current one.
        #[arg(long)]
        version: Option<i64>,
    },
    /// Write one document as a new version.
    Edit {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The store name.
        store: String,
        /// The document path.
        path: String,
        /// The local file to write; `-` (or omitted) reads stdin.
        #[arg(long)]
        from: Option<String>,
    },
    /// List a store's versions.
    Log {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The store name.
        store: String,
        /// Only this document's versions.
        #[arg(long)]
        path: Option<String>,
        /// How many rows to return.
        #[arg(long, default_value = "100")]
        limit: i64,
        /// Resume from this cursor.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Restore one version as the new current version.
    Restore {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The store name.
        store: String,
        /// The document path.
        path: String,
        /// The version to restore.
        version: i64,
    },
    /// Dream a store (`dream <store>`), or decide a dream's candidate set
    /// (`dream approve <dream>`, `dream deny <dream>`).
    #[command(args_conflicts_with_subcommands = true)]
    Dream {
        /// Approves or denies a dream's candidate set, instead of dreaming.
        #[command(subcommand)]
        action: Option<DreamAction>,
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The store to dream over. A person's memory is a store of its own
        /// (SPEC-0004), so there is no person to name inside one.
        store: Option<String>,
        /// How far back to read transcripts, e.g. `7d`.
        #[arg(long)]
        since: Option<String>,
        /// Apply the candidate set as the requester as soon as the dreamer
        /// records it, instead of waiting for an approval (§11c.3).
        #[arg(long)]
        apply: bool,
    },
    /// Move every per-user namespace of the org's stores into a store of its
    /// own, `<store>-<person>`, owned by that person (SPEC-0004 §4). A dry
    /// run unless `--apply`; an org admin's to run, once, and safe to run
    /// again.
    SplitUsers {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// Move them. Without it the answer says what would move.
        #[arg(long)]
        apply: bool,
    },
}

/// What `daimyoctl memory dream` does besides starting one (§11c.3).
#[derive(Debug, Subcommand)]
pub enum DreamAction {
    /// Apply a dream's candidate set as new memory versions. Only the first
    /// approval of a candidate set applies it.
    Approve {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The dream's id.
        dream: String,
    },
    /// Discard a dream's candidate set; it is never applied.
    Deny {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The dream's id.
        dream: String,
    },
}
