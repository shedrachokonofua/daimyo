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
        /// Continue an existing session instead of creating one.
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
        /// Optional stable lookup key for creating or reusing a keyed session
        /// (SPEC-0005 Stage 2).
        #[arg(long)]
        key: Option<String>,
        /// Policy when `--key` matches a previously closed session
        /// (`recreate`, `drop`, or `reject`).
        #[arg(long)]
        on_closed: Option<String>,
    },
    /// List, create, read, close, upgrade or manage alarms on sessions.
    Sessions {
        /// The subcommand.
        #[command(subcommand)]
        action: SessionsAction,
    },
    /// Create, inspect, message, manage work items on, and stream runtime swarms.
    #[command(visible_alias = "swarm")]
    Swarms {
        /// The subcommand.
        #[command(subcommand)]
        action: SwarmsAction,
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
    /// Read and write StateStores and DocStores (#21-#23).
    Stores {
        /// The subcommand.
        #[command(subcommand)]
        action: StoresAction,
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

/// The `sessions` subcommands (§14.4, SPEC-0005).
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
        /// Restrict to a state (`hot`, `cold`, `closed`, or `open`).
        #[arg(long)]
        state: Option<String>,
        /// Restrict to sessions with this stable lookup key (SPEC-0005 Stage 2).
        #[arg(long)]
        key: Option<String>,
        /// Restrict to sessions forked from this one (§11a.7).
        #[arg(long)]
        forked_from: Option<String>,
        /// Maximum number of rows.
        #[arg(long, default_value = "50")]
        limit: u32,
    },
    /// Create a session (or reuse an active keyed session).
    Create {
        /// `<org>/<project>/<agent>.<operation>`.
        target: String,
        /// Optional stable lookup key scoped to `(org, project, agent, owner)`.
        #[arg(long)]
        key: Option<String>,
        /// Policy when `--key` matches a closed session (`recreate`, `drop`, `reject`).
        #[arg(long)]
        on_closed: Option<String>,
        /// Endpoint to resolve the revision from; absent means `stable`.
        #[arg(long)]
        endpoint: Option<String>,
        /// Idle TTL before a hot session cools, e.g. `10m`.
        #[arg(long)]
        idle_ttl: Option<String>,
        /// Maximum session lifetime, e.g. `7d`.
        #[arg(long)]
        max_lifetime: Option<String>,
        /// Optional JSON object queued as the first turn.
        #[arg(long)]
        message: Option<String>,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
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
    /// Show a session machine: state, data, what it accepts, inbox and journal.
    /// With `--probe`, dry-run the machine on a message or signal instead.
    Machine {
        /// The session id.
        id: String,
        /// Dry-run this kind of item (`message` or `signal`); nothing is written.
        #[arg(long)]
        probe: Option<String>,
        /// The probe signal's name.
        #[arg(long)]
        name: Option<String>,
        /// The probe's JSON payload.
        #[arg(long)]
        input: Option<String>,
    },
    /// Deliver a message or a named signal into a session machine's inbox.
    Inbox {
        /// The session id.
        id: String,
        /// `message` (default) or `signal`.
        #[arg(long, default_value = "message")]
        kind: String,
        /// The signal's name.
        #[arg(long)]
        name: Option<String>,
        /// The JSON payload (a bare string is sent as text).
        #[arg(long)]
        input: Option<String>,
    },
    /// List, schedule or cancel durable wake-up alarms on a session (SPEC-0005 Stage 2).
    Alarms {
        /// The subcommand.
        #[command(subcommand)]
        action: SessionAlarmsAction,
    },
}

/// The `sessions alarms` subcommands (SPEC-0005 Stage 2).
#[derive(Debug, Subcommand)]
pub enum SessionAlarmsAction {
    /// List pending alarms on a session.
    Ls {
        /// The session id.
        id: String,
    },
    /// Schedule a durable alarm that wakes a session with `message`.
    Set {
        /// The session id.
        id: String,
        /// Wake-up message delivered to the session when the alarm fires.
        #[arg(long)]
        message: String,
        /// Delay in seconds from now (`5..=2592000`; mutually exclusive with `--fire-at`).
        #[arg(long, conflicts_with = "fire_at")]
        delay_seconds: Option<u64>,
        /// Absolute RFC3339 UTC timestamp when the alarm fires (mutually exclusive with `--delay-seconds`).
        #[arg(long, conflicts_with = "delay_seconds")]
        fire_at: Option<String>,
        /// Optional JSON object echoed in the alarm delivery.
        #[arg(long)]
        payload: Option<String>,
    },
    /// Cancel a pending alarm on a session.
    Cancel {
        /// The session id.
        id: String,
        /// The alarm id to cancel.
        alarm_id: String,
    },
}

/// The `swarms` subcommands (SPEC-0005).
#[derive(Debug, Subcommand)]
pub enum SwarmsAction {
    /// Create a runtime swarm (or reuse an active keyed swarm).
    Create {
        /// The organization (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
        /// The project owning the swarm.
        #[arg(long)]
        project: String,
        /// Optional JSON or YAML request file (`CreateSwarmRequest`); flags override fields.
        #[arg(short, long)]
        file: Option<PathBuf>,
        /// Optional stable lookup key scoped to `(org, project, owner)`.
        #[arg(long)]
        key: Option<String>,
        /// Policy when `--key` matches a closed swarm (`recreate`, `drop`, `reject`).
        #[arg(long)]
        on_closed: Option<String>,
        /// Swarm lifetime, e.g. `4h` (default `4h`, max `30d`).
        #[arg(long)]
        ttl: Option<String>,
        /// Optional total spend cap in USD.
        #[arg(long)]
        budget_usd: Option<f64>,
        /// Optional default per-turn spend cap in USD.
        #[arg(long)]
        member_turn_budget_usd: Option<f64>,
        /// Maximum causal hops for member-originated wakes (default 6, max 32).
        #[arg(long)]
        max_hops: Option<u32>,
        /// Maximum active members permitted (default 32, max 128).
        #[arg(long)]
        max_members: Option<u32>,
        /// Optional cap on concurrently hot member sessions.
        #[arg(long)]
        max_concurrent_sessions: Option<u32>,
        /// Approver principal for rolled-up member tool approvals, repeatable.
        #[arg(long)]
        approver: Vec<String>,
        /// Initial member shorthand `<agent>.<operation>[:<alias>][:warm]`, repeatable.
        #[arg(long)]
        member: Vec<String>,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// List runtime swarms in a project.
    Ls {
        /// The organization (defaults to `--org`).
        #[arg(long)]
        org: Option<String>,
        /// The project owning the swarms.
        #[arg(long)]
        project: String,
        /// Restrict to a state (`open`, `closing`, `closed`).
        #[arg(long)]
        state: Option<String>,
        /// Restrict to swarms with this lookup key.
        #[arg(long)]
        key: Option<String>,
        /// Maximum number of rows.
        #[arg(long, default_value = "50")]
        limit: u32,
    },
    /// Read one swarm and its member roster.
    Get {
        /// The swarm id.
        id: String,
    },
    /// Close a swarm and all of its member sessions atomically.
    Close {
        /// The swarm id.
        id: String,
    },
    /// List member sessions in a swarm.
    Members {
        /// The swarm id.
        id: String,
    },
    /// Add a member session to an open swarm.
    AddMember {
        /// The swarm id.
        id: String,
        /// `<agent>.<operation>`.
        target: String,
        /// Unique member alias inside the swarm (defaults to `<agent>`).
        #[arg(long)]
        alias: Option<String>,
        /// Endpoint to resolve revision from; absent means `stable`.
        #[arg(long)]
        endpoint: Option<String>,
        /// Idle TTL for the member session, e.g. `10m`.
        #[arg(long)]
        idle_ttl: Option<String>,
        /// Optional per-turn spend cap override in USD.
        #[arg(long)]
        turn_budget_usd: Option<f64>,
        /// Start the member session hot immediately instead of cold.
        #[arg(long)]
        warm: bool,
        /// Auto-post target alias for external members (defaults to `owner`).
        #[arg(long)]
        reply_to: Option<String>,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// Remove (close) a member session from a swarm by alias.
    RemoveMember {
        /// The swarm id.
        id: String,
        /// The active member alias to remove.
        alias: String,
    },
    /// Post a message to a swarm.
    Post {
        /// The swarm id.
        id: String,
        /// Message text body.
        #[arg(long)]
        body: String,
        /// Recipient alias (`owner` or member alias), repeatable; empty logs without waking.
        #[arg(long)]
        to: Vec<String>,
        /// Optional correlation id echoed in the message event.
        #[arg(long)]
        correlation_id: Option<String>,
        /// Steer running turns on target members instead of queueing (owner only).
        #[arg(long)]
        steer: bool,
        /// Idempotency key; a ULID is generated when absent.
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// List recorded `swarm.message` events.
    Messages {
        /// The swarm id.
        id: String,
        /// Return messages strictly after this sequence number.
        #[arg(long)]
        after: Option<i64>,
        /// Filter to messages from this sender alias.
        #[arg(long)]
        from: Option<String>,
        /// Maximum number of messages.
        #[arg(long, default_value = "50")]
        limit: u32,
    },
    /// List work items in a swarm.
    Items {
        /// The swarm id.
        id: String,
        /// Filter by status (`open`, `in_progress`, `blocked`, `done`, `canceled`).
        #[arg(long)]
        status: Option<String>,
        /// Filter by assigned member alias.
        #[arg(long)]
        assignee: Option<String>,
    },
    /// Create a work item in a swarm.
    ItemCreate {
        /// The swarm id.
        id: String,
        /// Short item title.
        #[arg(long)]
        title: String,
        /// Detailed context or instructions.
        #[arg(long, default_value = "")]
        description: String,
        /// Optional member alias to assign.
        #[arg(long)]
        assignee: Option<String>,
        /// Dependency work item id, repeatable.
        #[arg(long)]
        blocked_by: Vec<String>,
        /// Do not auto-wake the assignee when the last blocker completes.
        #[arg(long)]
        no_wake_on_unblock: bool,
    },
    /// Optimistically update a work item (compare-and-swap on `--version`).
    ItemUpdate {
        /// The swarm id.
        id: String,
        /// The work item id.
        item_id: String,
        /// Expected current CAS version of the item.
        #[arg(long)]
        version: i64,
        /// Updated title.
        #[arg(long)]
        title: Option<String>,
        /// Updated description.
        #[arg(long)]
        description: Option<String>,
        /// Updated status (`open`, `in_progress`, `blocked`, `done`, `canceled`).
        #[arg(long)]
        status: Option<String>,
        /// Assign to this member alias.
        #[arg(long, conflicts_with = "unassign")]
        assignee: Option<String>,
        /// Clear the current assignee.
        #[arg(long, conflicts_with = "assignee")]
        unassign: bool,
        /// Lease duration when claiming/renewing `in_progress`, e.g. `15m`.
        #[arg(long)]
        lease_ttl: Option<String>,
        /// Structured JSON result payload (`null` clears it).
        #[arg(long)]
        result: Option<String>,
    },
    /// Read recent swarm events, or stream live events with `--follow`.
    Events {
        /// The swarm id.
        id: String,
        /// Resume strictly after this sequence number (with `--follow`).
        #[arg(long)]
        after: Option<i64>,
        /// Maximum recent events to fetch when not following.
        #[arg(long, default_value = "100")]
        limit: u32,
        /// Stream live events over SSE until the swarm closes.
        #[arg(short, long)]
        follow: bool,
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
    /// Explain whether an event or signal would wake a run's waits, and why
    /// not. A dry run: nothing is delivered or consumed.
    Explain {
        /// The workflow run id.
        id: String,
        /// Explain a signal already in the run's inbox, by id.
        #[arg(long, conflicts_with_all = ["signal", "event"])]
        signal_id: Option<String>,
        /// Explain a signal not yet sent, by name (input from `--input`).
        #[arg(long, conflicts_with = "event")]
        signal: Option<String>,
        /// A CloudEvent JSON file to explain against `waitEvent` steps.
        #[arg(long, requires = "subject")]
        event: Option<std::path::PathBuf>,
        /// The NATS subject the event arrives on.
        #[arg(long)]
        subject: Option<String>,
        /// The signal input, as JSON.
        #[arg(long, default_value = "null")]
        input: String,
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

/// What `daimyoctl stores` does (#21-#23).
///
/// A StateStore holds versioned JSON records by collection and id, queried
/// through declared projections; a DocStore holds documents changed by
/// patch ops with stale-read checks.
#[derive(Debug, Subcommand)]
pub enum StoresAction {
    /// List a project's stores the caller can read.
    Ls {
        /// The org; defaults to the configured one.
        #[arg(long)]
        org: Option<String>,
        /// The project.
        #[arg(long)]
        project: String,
    },
    /// Show one store.
    Get {
        /// The store name.
        store: String,
    },
    /// Read one StateStore record.
    Read {
        /// The store name.
        store: String,
        /// The collection.
        collection: String,
        /// The record id.
        id: String,
    },
    /// Write one StateStore record: put, patch, delete, restore, inc or dec.
    Write {
        /// The store name.
        store: String,
        /// The collection.
        collection: String,
        /// The record id.
        id: String,
        /// `put` (default), `patch`, `delete`, `restore`, `inc` or `dec`.
        #[arg(long)]
        op: Option<String>,
        /// The record (put) or merge patch (patch), as JSON; `-` reads stdin.
        #[arg(long)]
        data: Option<String>,
        /// Optimistic-concurrency guard; 0 creates.
        #[arg(long)]
        expected_version: Option<i64>,
        /// restore: the version to bring back.
        #[arg(long)]
        restore_version: Option<i64>,
        /// inc/dec: the dotted counter field.
        #[arg(long)]
        field: Option<String>,
        /// inc/dec: the positive amount (default 1).
        #[arg(long)]
        by: Option<i64>,
        /// inc/dec: the floor.
        #[arg(long, allow_hyphen_values = true)]
        min: Option<i64>,
        /// inc/dec: the ceiling.
        #[arg(long, allow_hyphen_values = true)]
        max: Option<i64>,
        /// Retry identity: a repeat answers from its receipt.
        #[arg(long)]
        request_id: Option<String>,
        /// put: expire after this many seconds.
        #[arg(long)]
        ttl_secs: Option<u64>,
        /// Fence the write with a held lease: `resource:fencingToken`.
        #[arg(long)]
        fence: Option<String>,
    },
    /// List one record's versions, newest first.
    History {
        /// The store name.
        store: String,
        /// The collection.
        collection: String,
        /// The record id.
        id: String,
    },
    /// Query a StateStore through a projection.
    Query {
        /// The store name.
        store: String,
        /// The projection.
        projection: String,
        /// A filter `field:op:value` (op eq, ne, gt, gte, lt, lte, exists;
        /// value as JSON or text); repeatable, ANDed.
        #[arg(long = "filter")]
        filters: Vec<String>,
        /// Sort by this projected field.
        #[arg(long)]
        sort: Option<String>,
        /// Sort descending.
        #[arg(long)]
        desc: bool,
        /// At most this many rows (up to 100).
        #[arg(long)]
        limit: Option<i64>,
        /// Resume from this cursor.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Read one DocStore document with its version.
    DocGet {
        /// The store name.
        store: String,
        /// The document.
        doc: String,
    },
    /// Apply one change to a DocStore document.
    DocPatch {
        /// The store name.
        store: String,
        /// The document.
        doc: String,
        /// The ops, as a JSON array; `-` reads stdin.
        #[arg(long)]
        ops: String,
        /// The version read; edits to paths changed since are refused.
        #[arg(long)]
        read_version: Option<String>,
        /// `error` (default) or `merge`.
        #[arg(long)]
        on_stale: Option<String>,
        /// A commit message.
        #[arg(long)]
        message: Option<String>,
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
