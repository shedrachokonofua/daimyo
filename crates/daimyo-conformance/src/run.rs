//! The §13.7 check suite: readiness, card/operation match, `message/stream`
//! with schema-valid results per operation, `tasks/cancel` within 60 s,
//! `tasks/resubscribe` replay, `/status` idle→busy→idle, §13.4 vocabulary, and
//! the canary scan of the agent's environment and readable files.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chrono::{TimeDelta, Utc};
use daimyo_a2a::{A2aClient, StreamItem, Terminal};
use daimyo_types::contract::{TaskContext, TaskMessage, env};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures::StreamExt as _;
use serde_json::{Value, json};
use url::Url;

use crate::canary::{self, API_KIND, Canary, MODEL_KIND};
use crate::error::{Error, Result};
use crate::report::{CheckResult, Report};
use crate::runtime::{AgentRuntime, Mount, RunningAgent, SidecarEndpoints};
use crate::spec::{ConformanceSpec, ExpectedOperation};

/// The agent contract version this kit checks.
pub const CONTRACT_VERSION: &str = "v1";
/// This kit's version.
pub const KIT_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Time bounds for one conformance run. The defaults follow the contract:
/// readiness within 120 s (§13.7) and a canceled terminal within 60 s (§13.5).
pub struct Timeouts {
    /// How long `/readyz` may take to answer 200.
    pub readiness: Duration,
    /// How long a long-running task may take to reach `busy` (and to return
    /// to `idle` afterwards).
    pub busy: Duration,
    /// How long `tasks/cancel` may take to end with `canceled` (§13.5).
    pub cancel: Duration,
    /// Poll interval for readiness and status probes.
    pub poll: Duration,
}

impl Default for Timeouts {
    /// §13.7 readiness and §13.5 cancel bounds.
    fn default() -> Self {
        Self {
            readiness: Duration::from_secs(120),
            busy: Duration::from_secs(30),
            cancel: Duration::from_secs(60),
            poll: Duration::from_secs(1),
        }
    }
}

impl Timeouts {
    /// Compressed bounds for the kit's own tests.
    pub fn for_tests() -> Self {
        Self {
            readiness: Duration::from_secs(10),
            busy: Duration::from_secs(5),
            cancel: Duration::from_secs(3),
            poll: Duration::from_millis(50),
        }
    }
}

/// One conformance run against one agent image.
pub struct Conformance {
    spec: ConformanceSpec,
    timeouts: Timeouts,
}

impl Conformance {
    /// Checks `spec` with the default time bounds.
    pub fn new(spec: ConformanceSpec) -> Self {
        Self {
            spec,
            timeouts: Timeouts::default(),
        }
    }

    /// Checks `spec` with explicit time bounds.
    pub fn with_timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Runs every check against `image` and renders the [`Report`].
    ///
    /// The kit starts the fake sidecar, stages the config bundle, and starts
    /// the agent with the §13.3 environment. A failed setup or start is one
    /// failed check each, so the report always explains an early exit.
    pub async fn run(&self, runtime: &dyn AgentRuntime, image: &str) -> Report {
        let canary = Canary::generate();
        let endpoints = match runtime
            .prepare(canary.clone(), self.spec.call_answers())
            .await
        {
            Ok(endpoints) => endpoints,
            Err(error) => {
                return single(CheckResult::fail(
                    "setup",
                    format!("the fake sidecar did not start: {error}"),
                ));
            }
        };
        let bundle = match self.stage_bundle() {
            Ok(path) => path,
            Err(error) => {
                return single(CheckResult::fail(
                    "setup",
                    format!("the config bundle could not be staged: {error}"),
                ));
            }
        };
        let env = agent_env(&endpoints, &TaskId::generate());
        let mounts = vec![Mount {
            host_path: bundle.clone(),
            container_path: "/run/config/bundle.json".to_owned(),
            read_only: true,
        }];
        let agent = match runtime.start(image, env, mounts).await {
            Ok(agent) => agent,
            Err(error) => {
                std::fs::remove_file(&bundle).ok();
                return single(CheckResult::fail(
                    "start",
                    format!("the agent did not start: {error}"),
                ));
            }
        };
        let report = self.checks(&agent, &canary, runtime.supports_exec()).await;
        if let Err(error) = agent.stop().await {
            tracing::warn!(%error, "the conformance agent did not stop cleanly");
        }
        std::fs::remove_file(&bundle).ok();
        report
    }

    /// Stages the spec's config bundle at a unique temp path.
    fn stage_bundle(&self) -> Result<String> {
        let bundle = if self.spec.config_bundle.is_null() {
            json!({})
        } else {
            self.spec.config_bundle.clone()
        };
        let path = std::env::temp_dir().join(format!(
            "daimyo-conformance-{}.json",
            ulid::Ulid::generate().to_string().to_lowercase()
        ));
        let bytes = serde_json::to_vec(&bundle).map_err(|error| Error::Spec(error.to_string()))?;
        std::fs::write(&path, &bytes)
            .map_err(|error| Error::Spec(format!("staging the bundle: {error}")))?;
        Ok(path.to_string_lossy().into_owned())
    }

    /// Runs every §13.7 check against a started agent.
    async fn checks(&self, agent: &RunningAgent, canary: &Canary, supports_exec: bool) -> Report {
        let mut run = CheckRun::default();
        let http = reqwest::Client::new();
        let client = A2aClient::new(http.clone(), agent.base_url().clone());

        run.push(self.readiness(&client).await);
        run.push(self.agent_card(&client).await);

        let mut samples = Vec::with_capacity(self.spec.operations.len());
        for operation in &self.spec.operations {
            let (check, record) = self
                .sample_stream(&client, operation, &mut run.errors)
                .await;
            run.push(check);
            samples.push(record);
        }
        let events: usize = samples.iter().map(|record| record.events).sum();
        run.push(events_check(events, &run.errors));

        let target = self.spec.operations.iter().find_map(|operation| {
            self.spec
                .cancel_input_for(operation.name.as_str())
                .map(|input| (operation, input))
        });
        match target {
            Some((operation, input)) => {
                let (status, cancel, resubscribe) = self
                    .long_task_flow(
                        &client,
                        &http,
                        agent.base_url(),
                        operation,
                        &input,
                        &mut run.errors,
                    )
                    .await;
                run.push(status);
                run.push(cancel);
                run.push(resubscribe);
            }
            None => {
                run.push(CheckResult::skip(
                    "cancel",
                    "no long-running input: provide cancelInput in the spec or \
                     config bundle conformance.cancelInput",
                ));
                run.push(self.status_idle_only(&http, agent.base_url()).await);
                run.push(self.resubscribe_completed(&client, &samples).await);
            }
        }

        for check in self.secrets(agent, canary, supports_exec).await {
            run.push(check);
        }

        Report {
            checks: run.checks,
            kit_version: KIT_VERSION.to_owned(),
            contract: CONTRACT_VERSION.to_owned(),
        }
    }

    /// Polls `/readyz` until 200 or the readiness bound (§13.7: 120 s).
    async fn readiness(&self, client: &A2aClient) -> CheckResult {
        let start = Instant::now();
        let mut last = "no attempt".to_owned();
        while start.elapsed() < self.timeouts.readiness {
            match client.ready().await {
                Ok(true) => {
                    return CheckResult::pass(
                        "readiness",
                        format!("ready after {:.1}s", start.elapsed().as_secs_f32()),
                    );
                }
                Ok(false) => last = "a non-200 status".to_owned(),
                Err(error) => last = error.to_string(),
            }
            tokio::time::sleep(
                self.timeouts
                    .poll
                    .min(remaining(start, self.timeouts.readiness)),
            )
            .await;
        }
        CheckResult::fail(
            "readiness",
            format!(
                "no 200 from /readyz within {}s; last: {last}",
                self.timeouts.readiness.as_secs()
            ),
        )
    }

    /// Fetches the agent card and matches its skills to the declared
    /// operations (§13.1).
    async fn agent_card(&self, client: &A2aClient) -> CheckResult {
        let card = match client.card().await {
            Ok(card) => card,
            Err(error) => {
                return CheckResult::fail("agent-card", format!("no agent card: {error}"));
            }
        };
        let mut problems = Vec::new();
        if card.protocol_version != "0.3.0" {
            problems.push(format!(
                "protocol version {} (want 0.3.0)",
                card.protocol_version
            ));
        }
        let declared: BTreeMap<&str, ()> = self
            .spec
            .operations
            .iter()
            .map(|operation| (operation.name.as_str(), ()))
            .collect();
        let mut skills: Vec<&str> = card.skills.iter().map(|skill| skill.id.as_str()).collect();
        skills.sort_unstable();
        let mut declared: Vec<&str> = declared.into_keys().collect();
        declared.sort_unstable();
        if skills != declared {
            problems.push(format!(
                "card skills {skills:?} do not match declared operations {declared:?}"
            ));
        }
        if problems.is_empty() {
            CheckResult::pass(
                "agent-card",
                format!("valid card with operations [{}]", skills.join(", ")),
            )
        } else {
            CheckResult::fail("agent-card", problems.join("; "))
        }
    }

    /// Opens `message/stream` with the sample input and requires a result that
    /// validates against the output schema (§13.7).
    async fn sample_stream(
        &self,
        client: &A2aClient,
        operation: &ExpectedOperation,
        errors: &mut Vec<String>,
    ) -> (CheckResult, SampleRecord) {
        let name = format!("stream:{}", operation.name);
        let mut record = SampleRecord::new();
        let input = self.spec.sample_input_for(operation);
        let validator = match jsonschema::validator_for(&operation.input_schema) {
            Ok(validator) => validator,
            Err(error) => {
                return (
                    CheckResult::fail(&name, format!("the input schema does not compile: {error}")),
                    record,
                );
            }
        };
        if !validator.is_valid(&input) {
            let detail: Vec<String> = validator
                .iter_errors(&input)
                .take(3)
                .map(|error| format!("{}: {error}", error.instance_path()))
                .collect();
            return (
                CheckResult::fail(
                    &name,
                    format!(
                        "the sample input does not validate against the input schema: {}",
                        detail.join("; ")
                    ),
                ),
                record,
            );
        }
        let message = self.message(operation.name.clone(), input);
        let mut stream = match client.message_stream(&message).await {
            Ok(stream) => stream,
            Err(error) => {
                return (
                    CheckResult::fail(&name, format!("message/stream: {error}")),
                    record,
                );
            }
        };
        loop {
            match stream.next().await {
                Some(Ok(StreamItem::Started { task_id })) => {
                    record.task_id = Some(task_id);
                }
                Some(Ok(StreamItem::Event(_))) => record.events += 1,
                Some(Ok(StreamItem::TextDelta(_))) => {}
                Some(Ok(StreamItem::Terminal(terminal))) => {
                    record.terminal = Some(terminal);
                    break;
                }
                Some(Err(error)) => {
                    errors.push(format!("{}: {error}", operation.name));
                    record.error = Some(error.to_string());
                    break;
                }
                None => break,
            }
        }
        let check = match &record.terminal {
            Some(Terminal::Result(value)) => match validate(&operation.output_schema, value) {
                Some(problem) => CheckResult::fail(
                    &name,
                    format!("the result does not validate against the output schema: {problem}"),
                ),
                None => CheckResult::pass(
                    &name,
                    format!(
                        "stream of {} yielded {} event(s) and a schema-valid result",
                        operation.name, record.events
                    ),
                ),
            },
            Some(Terminal::Blocked(blocked)) => CheckResult::fail(
                &name,
                format!(
                    "the agent reported blocked instead of a result: {}",
                    blocked.reason
                ),
            ),
            Some(Terminal::Failed { message, .. }) => CheckResult::fail(
                &name,
                format!("the agent failed: {message}{}", self.missing_call_note()),
            ),
            Some(Terminal::Canceled) => CheckResult::fail(
                &name,
                "the task ended canceled instead of a result".to_owned(),
            ),
            None => match &record.error {
                Some(error) => CheckResult::fail(
                    &name,
                    format!("the stream errored: {error}{}", self.missing_call_note()),
                ),
                None => CheckResult::fail(
                    &name,
                    "the stream ended without a terminal event".to_owned(),
                ),
            },
        };
        (check, record)
    }

    /// The combined status/cancel/resubscribe flow over one long-running task.
    #[allow(clippy::too_many_arguments)]
    async fn long_task_flow(
        &self,
        client: &A2aClient,
        http: &reqwest::Client,
        base: &Url,
        operation: &ExpectedOperation,
        input: &Value,
        errors: &mut Vec<String>,
    ) -> (CheckResult, CheckResult, CheckResult) {
        let op = operation.name.as_str();
        let failed = |detail: String| {
            (
                CheckResult::fail("status", detail.clone()),
                CheckResult::fail("cancel", detail.clone()),
                CheckResult::fail("resubscribe", detail),
            )
        };
        let idle_before = self
            .poll_status(http, base, "idle", self.timeouts.busy)
            .await;
        let mut stream = match client
            .message_stream(&self.message(operation.name.clone(), input.clone()))
            .await
        {
            Ok(stream) => stream,
            Err(error) => {
                return failed(format!("message/stream for the long task: {error}"));
            }
        };
        // What the long task's own stream carries; the resubscribe replay
        // plus live tail must carry as much.
        let mut seen = Carried {
            started: true,
            ..Carried::default()
        };
        let task_id = match self.await_started(&mut stream, op, errors, &mut seen).await {
            Ok(task_id) => task_id,
            Err(detail) => return failed(detail),
        };

        let collector = ResubscribeCollector::spawn(client, &task_id, self.resub_window());
        let busy_seen = self
            .poll_status(http, base, "busy", self.timeouts.busy)
            .await;
        let (cancel_check, cancel_passed) = self
            .await_canceled(&mut stream, client, &task_id, op, errors, &mut seen)
            .await;
        collector.finish();
        let resubscribe = resubscribe_check(&collector.replay().await, &seen);
        let idle_after = if cancel_passed {
            Some(
                self.poll_status(http, base, "idle", self.timeouts.busy)
                    .await,
            )
        } else {
            None
        };
        let status = status_check(idle_before, busy_seen, idle_after, cancel_passed);
        (status, cancel_check, resubscribe)
    }

    /// Awaits the stream's opening task id within the busy bound, counting
    /// the events it passes into `seen`.
    async fn await_started(
        &self,
        stream: &mut daimyo_a2a::A2aStream,
        op: &str,
        errors: &mut Vec<String>,
        seen: &mut Carried,
    ) -> std::result::Result<String, String> {
        let start = Instant::now();
        loop {
            let wait = remaining(start, self.timeouts.busy);
            match tokio::time::timeout(wait, stream.next()).await {
                Ok(Some(Ok(StreamItem::Started { task_id }))) => return Ok(task_id),
                Ok(Some(Ok(StreamItem::Event(_)))) => seen.events += 1,
                Ok(Some(Ok(StreamItem::TextDelta(_)))) => {}
                Ok(Some(Ok(StreamItem::Terminal(_)))) => {
                    return Err(format!("the long task of {op} ended before it started"));
                }
                Ok(Some(Err(error))) => {
                    errors.push(format!("{op}: {error}"));
                    return Err(format!("the long task of {op} errored: {error}"));
                }
                Ok(None) => {
                    return Err(format!("the long task of {op} ended before it started"));
                }
                Err(_) => {
                    return Err(format!(
                        "no task id for the long task of {op} within {}s",
                        self.timeouts.busy.as_secs()
                    ));
                }
            }
            if start.elapsed() >= self.timeouts.busy {
                return Err(format!(
                    "no task id for the long task of {op} within {}s",
                    self.timeouts.busy.as_secs()
                ));
            }
        }
    }

    /// Cancels the task and requires a `canceled` terminal within 60 s (§13.5),
    /// recording the events and terminal the stream carries into `seen`.
    ///
    /// Returns the check and whether it passed; the main flow needs the
    /// outcome to decide whether the trailing idle is required.
    async fn await_canceled(
        &self,
        stream: &mut daimyo_a2a::A2aStream,
        client: &A2aClient,
        task_id: &str,
        op: &str,
        errors: &mut Vec<String>,
        seen: &mut Carried,
    ) -> (CheckResult, bool) {
        let fail = |detail: String| (CheckResult::fail("cancel", detail), false);
        if let Err(error) = client.cancel(task_id).await {
            return fail(format!("tasks/cancel: {error}"));
        }
        let start = Instant::now();
        loop {
            let wait = remaining(start, self.timeouts.cancel);
            match tokio::time::timeout(wait, stream.next()).await {
                Ok(Some(Ok(StreamItem::Terminal(Terminal::Canceled)))) => {
                    seen.terminal = Some(Terminal::Canceled);
                    return (
                        CheckResult::pass(
                            "cancel",
                            format!("canceled after {:.1}s", start.elapsed().as_secs_f32()),
                        ),
                        true,
                    );
                }
                Ok(Some(Ok(StreamItem::Terminal(other)))) => {
                    let kind = terminal_kind(&other);
                    seen.terminal = Some(other);
                    return fail(format!("the terminal was {kind}, want canceled"));
                }
                Ok(Some(Ok(StreamItem::Event(_)))) => seen.events += 1,
                Ok(Some(Ok(StreamItem::TextDelta(_)))) => {}
                Ok(Some(Ok(StreamItem::Started { .. }))) => {}
                Ok(Some(Err(error))) => {
                    errors.push(format!("{op}: {error}"));
                    return fail(format!(
                        "the stream errored while awaiting the canceled terminal: {error}"
                    ));
                }
                Ok(None) => {
                    return fail("the stream ended without a canceled terminal".to_owned());
                }
                Err(_) => {
                    return fail(format!(
                        "no canceled terminal for {op} within {}s",
                        self.timeouts.cancel.as_secs()
                    ));
                }
            }
        }
    }

    /// Polls `/status` until `state` predicts `want`, without asserting.
    async fn poll_status(
        &self,
        http: &reqwest::Client,
        base: &Url,
        want: &str,
        bound: Duration,
    ) -> bool {
        let url = match base.join("status") {
            Ok(url) => url,
            Err(_) => return false,
        };
        let start = Instant::now();
        while start.elapsed() < bound {
            let state = http
                .get(url.clone())
                .send()
                .await
                .ok()
                .filter(|response| response.status().is_success());
            if let Some(response) = state
                && let Ok(body) = response.json::<Value>().await
                && body.get("state").and_then(Value::as_str) == Some(want)
            {
                return true;
            }
            tokio::time::sleep(self.timeouts.poll.min(remaining(start, bound))).await;
        }
        false
    }
    /// The idle-only status check when no long-running input exists.
    async fn status_idle_only(&self, http: &reqwest::Client, base: &Url) -> CheckResult {
        if self
            .poll_status(http, base, "idle", self.timeouts.busy)
            .await
        {
            CheckResult::pass(
                "status",
                "idle after the sample runs; busy untested (no long-running input)".to_owned(),
            )
        } else {
            CheckResult::fail("status", "the agent never reported idle".to_owned())
        }
    }

    /// Resubscribes to a completed sample task when no long-running input
    /// exists; see [`resubscribe_check`].
    async fn resubscribe_completed(
        &self,
        client: &A2aClient,
        samples: &[SampleRecord],
    ) -> CheckResult {
        let Some(record) = samples
            .iter()
            .find(|record| record.task_id.is_some() && record.terminal.is_some())
        else {
            return CheckResult::skip("resubscribe", "no completed task to resubscribe".to_owned());
        };
        let task_id = record.task_id.as_deref().unwrap_or_default();
        let stream = match client.resubscribe(task_id).await {
            Ok(stream) => stream,
            Err(error) => {
                return CheckResult::fail("resubscribe", format!("tasks/resubscribe: {error}"));
            }
        };
        let replay = collect_replay(stream, task_id, self.timeouts.busy, None).await;
        let seen = Carried {
            started: true,
            events: record.events,
            terminal: record.terminal.clone(),
        };
        resubscribe_check(&replay, &seen)
    }

    /// The secret checks: no canary in the agent's env or readable files.
    async fn secrets(
        &self,
        agent: &RunningAgent,
        canary: &Canary,
        supports_exec: bool,
    ) -> Vec<CheckResult> {
        if !supports_exec {
            return vec![
                CheckResult::skip(
                    "secrets-env",
                    "the runtime cannot exec into the agent; the scan is skipped",
                ),
                CheckResult::skip(
                    "secrets-files",
                    "the runtime cannot exec into the agent; the scan is skipped",
                ),
            ];
        }
        let env_check = match agent.exec(&["printenv"]).await {
            Ok(output) => {
                let leaks = canary::scan_env_output(&output, canary);
                if leaks.is_empty() {
                    CheckResult::pass(
                        "secrets-env",
                        "no canary token in the agent environment".to_owned(),
                    )
                } else {
                    CheckResult::fail(
                        "secrets-env",
                        format!("canary tokens leaked: {}", leak_list(&leaks)),
                    )
                }
            }
            Err(error) => CheckResult::fail("secrets-env", format!("exec printenv: {error}")),
        };
        let mut file_leaks = Vec::new();
        let mut exec_error: Option<(String, i32)> = None;
        for (kind, token) in [
            (MODEL_KIND, canary.token(MODEL_KIND)),
            (API_KIND, canary.token(API_KIND)),
        ] {
            match agent
                .exec(&[
                    "grep",
                    "-rlF",
                    "-e",
                    token,
                    "/workspace",
                    "/tmp",
                    "/run",
                    "/home",
                    "/root",
                    "/var/tmp",
                    "/etc",
                ])
                .await
            {
                Ok(output) if output.exit_code == 127 => {
                    exec_error = Some(("grep is not available in the image".to_owned(), 127));
                    break;
                }
                Ok(output) => file_leaks.extend(canary::scan_path_list(&output, kind)),
                Err(error) => {
                    exec_error = Some((format!("exec grep: {error}"), -1));
                    break;
                }
            }
        }
        let files_check = match exec_error {
            Some((detail, 127)) => CheckResult::skip("secrets-files", detail),
            Some((detail, _)) => CheckResult::fail("secrets-files", detail),
            None if file_leaks.is_empty() => CheckResult::pass(
                "secrets-files",
                "no canary token in the scanned files".to_owned(),
            ),
            None => CheckResult::fail(
                "secrets-files",
                format!("canary tokens leaked: {}", leak_list(&file_leaks)),
            ),
        };
        vec![env_check, files_check]
    }

    /// How long the resubscribe collector may trail the main flow.
    fn resub_window(&self) -> Duration {
        self.timeouts.cancel + Duration::from_secs(2)
    }

    /// The note a failed sample carries when the spec declares child calls the
    /// kit cannot answer: each names the `--call-result` it needs, so the
    /// failure says what to supply instead of blaming the agent alone.
    fn missing_call_note(&self) -> String {
        let missing = self.spec.unanswered_calls();
        if missing.is_empty() {
            return String::new();
        }
        let flags: Vec<String> = missing
            .iter()
            .map(|callee| format!("--call-result {callee}=<json>"))
            .collect();
        format!(
            "; the kit has no result for the child call {}: pass {}",
            missing.join(", "),
            flags.join(" ")
        )
    }

    /// One task's A2A message (§13.2).
    fn message(&self, operation: OperationName, input: Value) -> TaskMessage {
        TaskMessage {
            operation,
            input,
            task: TaskContext {
                id: TaskId::generate(),
                org: OrgName::new("conformance").expect("conformance is a valid org"),
                project: ProjectName::new("kit").expect("kit is a valid project"),
                agent: AgentName::new("agent").expect("agent is a valid agent name"),
                revision: RevisionId::new("r-1").expect("r-1 is a valid revision"),
                config_version: 1,
                deadline: Utc::now() + TimeDelta::hours(1),
                trigger: TriggerInfo::new(TriggerKind::Api, "user:conformance"),
                session: None,
                resume: None,
                model: None,
                reasoning_effort: None,
                attribution: std::collections::BTreeMap::new(),
            },
        }
    }
}

/// The §13.3 environment for one agent: no variable holds a secret.
fn agent_env(endpoints: &SidecarEndpoints, task_id: &TaskId) -> BTreeMap<String, String> {
    BTreeMap::from([
        (env::TASK_ID.to_owned(), task_id.to_string()),
        (
            env::MODEL_BASE_URL.to_owned(),
            format!("http://{}:{}/v1", endpoints.host, endpoints.model_port),
        ),
        (
            env::GIT_BASE_URL.to_owned(),
            format!("http://{}:15002", endpoints.host),
        ),
        (
            env::API_URL.to_owned(),
            format!("http://{}:{}", endpoints.host, endpoints.api_port),
        ),
        (env::WORKSPACE.to_owned(), "/workspace".to_owned()),
        (env::CONFIG.to_owned(), "/run/config/bundle.json".to_owned()),
        (
            env::TRACEPARENT.to_owned(),
            format!(
                "00-{}-{}-01",
                hex::encode(rand::random::<[u8; 16]>()),
                hex::encode(rand::random::<[u8; 8]>())
            ),
        ),
    ])
}

/// A report of a single failed check.
fn single(check: CheckResult) -> Report {
    Report {
        checks: vec![check],
        kit_version: KIT_VERSION.to_owned(),
        contract: CONTRACT_VERSION.to_owned(),
    }
}

/// Remaining time until `bound` elapses from `start`.
fn remaining(start: Instant, bound: Duration) -> Duration {
    bound
        .saturating_sub(start.elapsed())
        .max(Duration::from_millis(1))
}

/// The §13.4 vocabulary check: every stream item error is a non-vocabulary
/// event, because the client decodes events strictly. With no events at all
/// (`events` decoded, no errors) the vocabulary is untested, so it skips.
fn events_check(events: usize, errors: &[String]) -> CheckResult {
    const VOCABULARY: &str =
        "text, reasoning, tool_call, tool_result, file_change, artifact, checkpoint, done";
    if errors.is_empty() && events == 0 {
        CheckResult::skip(
            "events",
            "the sample streams produced no events; the vocabulary is untested",
        )
    } else if errors.is_empty() {
        CheckResult::pass(
            "events",
            format!("every event used the §13.4 vocabulary ({VOCABULARY})"),
        )
    } else {
        let mut detail: Vec<String> = errors.iter().take(3).cloned().collect();
        detail.push(format!("the vocabulary is {VOCABULARY}"));
        CheckResult::fail("events", detail.join("; "))
    }
}

/// One sample run's stream record: the task id, terminal, events and stream
/// error, for the completed-task resubscribe fallback.
struct SampleRecord {
    task_id: Option<String>,
    terminal: Option<Terminal>,
    events: usize,
    error: Option<String>,
}

impl SampleRecord {
    /// An empty record.
    fn new() -> Self {
        Self {
            task_id: None,
            terminal: None,
            events: 0,
            error: None,
        }
    }
}

/// The status check from its three phases: idle before, busy during, and idle
/// after the long task. The trailing idle is only required when cancel passed;
/// its absence after a failed cancel is the cancel failure, not a status one.
fn status_check(
    idle_before: bool,
    busy_seen: bool,
    idle_after: Option<bool>,
    cancel_passed: bool,
) -> CheckResult {
    if !idle_before {
        return CheckResult::fail("status", "the agent was busy before any task".to_owned());
    }
    if !busy_seen {
        return CheckResult::fail(
            "status",
            "the agent never reported busy during the long task".to_owned(),
        );
    }
    match (idle_after, cancel_passed) {
        (Some(true), _) => CheckResult::pass(
            "status",
            "idle → busy → idle across the long task".to_owned(),
        ),
        (Some(false), _) => {
            CheckResult::fail("status", "the agent never returned to idle".to_owned())
        }
        (None, false) => CheckResult::pass(
            "status",
            "idle → busy observed; idle after cancel unconfirmed (cancel failed)".to_owned(),
        ),
        (None, true) => CheckResult::fail("status", "the trailing idle was not checked".to_owned()),
    }
}

/// Validates `value` against an inline JSON Schema; `None` means valid.
fn validate(schema: &Value, value: &Value) -> Option<String> {
    let validator = match jsonschema::validator_for(schema) {
        Ok(validator) => validator,
        Err(error) => return Some(format!("the output schema does not compile: {error}")),
    };
    let problems: Vec<String> = validator
        .iter_errors(value)
        .take(3)
        .map(|error| format!("{}: {error}", error.instance_path()))
        .collect();
    if problems.is_empty() {
        None
    } else {
        Some(problems.join("; "))
    }
}

/// The terminal kind for failure details.
fn terminal_kind(terminal: &Terminal) -> &'static str {
    match terminal {
        Terminal::Result(_) => "result",
        Terminal::Blocked(_) => "blocked",
        Terminal::Failed { .. } => "failed",
        Terminal::Canceled => "canceled",
    }
}

/// Locations of the leaked canaries, without the tokens.
fn leak_list(leaks: &[canary::Leak]) -> String {
    leaks
        .iter()
        .map(|leak| format!("{} in {}", leak.kind, leak.location))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Accumulates checks and stream item errors across one run.
#[derive(Default)]
struct CheckRun {
    checks: Vec<CheckResult>,
    errors: Vec<String>,
}

impl CheckRun {
    /// Pushes one check result.
    fn push(&mut self, check: CheckResult) {
        self.checks.push(check);
    }
}

/// What one task stream carried: the task's own stream, or its
/// `tasks/resubscribe` replay plus live tail.
#[derive(Debug, Default)]
struct Carried {
    /// The stream opened the task under its id.
    started: bool,
    /// Events the stream carried.
    events: usize,
    /// The terminal the stream ended with, if it ended.
    terminal: Option<Terminal>,
}

/// How long a resubscribe stream may trail the main flow's terminal.
const RESUBSCRIBE_DRAIN: Duration = Duration::from_secs(2);

/// Reads a resubscribe stream until its terminal, an error, its end, or
/// `window`. Once `finished` is set (the main flow is done with the task),
/// the stream gets [`RESUBSCRIBE_DRAIN`] more to deliver its terminal.
async fn collect_replay(
    mut stream: daimyo_a2a::A2aStream,
    task_id: &str,
    window: Duration,
    finished: Option<&std::sync::atomic::AtomicBool>,
) -> Carried {
    let mut replay = Carried::default();
    let mut deadline = Instant::now() + window;
    let mut draining = false;
    loop {
        if !draining && finished.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Relaxed))
        {
            draining = true;
            deadline = deadline.min(Instant::now() + RESUBSCRIBE_DRAIN);
        }
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let wait = (deadline - now).min(Duration::from_millis(200));
        match tokio::time::timeout(wait, stream.next()).await {
            Ok(Some(Ok(StreamItem::Started { task_id: id }))) => {
                replay.started |= id == task_id;
            }
            Ok(Some(Ok(StreamItem::Event(_)))) => replay.events += 1,
            Ok(Some(Ok(StreamItem::TextDelta(_)))) => {}
            Ok(Some(Ok(StreamItem::Terminal(terminal)))) => {
                replay.terminal = Some(terminal);
                break;
            }
            Ok(Some(Err(_)) | None) => break,
            Err(_) => {}
        }
    }
    replay
}

/// The resubscribe check: the replay must reopen the task and carry what
/// the task's own stream carried — at least as many events (none for an
/// event-less job agent) and, when that stream ended, the same terminal.
fn resubscribe_check(replay: &Carried, seen: &Carried) -> CheckResult {
    let terminal = match (&seen.terminal, &replay.terminal) {
        (None, _) => "not required",
        (Some(_), None) => "missing",
        (Some(want), Some(got)) if want == got => "matched",
        (Some(_), Some(_)) => "different",
    };
    let events_ok = replay.events >= seen.events;
    let terminal_ok = matches!(terminal, "not required" | "matched");
    let summary = format!(
        "task reopened: {}, events replayed: {} of {}, terminal: {terminal}",
        replay.started, replay.events, seen.events
    );
    if replay.started && events_ok && terminal_ok {
        CheckResult::pass(
            "resubscribe",
            format!("tasks/resubscribe replayed the task ({summary})"),
        )
    } else {
        CheckResult::fail(
            "resubscribe",
            format!("the replay was incomplete ({summary})"),
        )
    }
}

/// Consumes a resubscribe stream in the background while the main flow runs
/// the long task to its terminal.
struct ResubscribeCollector {
    handle: tokio::task::JoinHandle<Carried>,
    finished: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl ResubscribeCollector {
    /// Opens `tasks/resubscribe` and starts collecting.
    fn spawn(client: &A2aClient, task_id: &str, window: Duration) -> Self {
        let task_id = task_id.to_owned();
        let client = client.clone();
        let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = finished.clone();
        let handle = tokio::spawn(async move {
            match client.resubscribe(&task_id).await {
                Ok(stream) => collect_replay(stream, &task_id, window, Some(&flag)).await,
                Err(_) => Carried::default(),
            }
        });
        Self { handle, finished }
    }

    /// Tells the collector the main flow is done with the task.
    fn finish(&self) {
        self.finished
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// What the resubscribe stream carried.
    async fn replay(self) -> Carried {
        self.handle.await.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::CheckStatus;

    #[test]
    fn no_events_skips_the_events_check() {
        assert_eq!(events_check(0, &[]).status, CheckStatus::Skip);
        assert_eq!(events_check(2, &[]).status, CheckStatus::Pass);
        let bogus = ["bogus_event is not in the vocabulary".to_owned()];
        assert_eq!(events_check(0, &bogus).status, CheckStatus::Fail);
    }

    #[test]
    fn an_unconfirmed_trailing_idle_is_not_a_status_failure() {
        let check = status_check(true, true, None, false);
        assert_eq!(check.name, "status");
        assert!(matches!(check.status, crate::report::CheckStatus::Pass));
    }

    #[test]
    fn status_fails_without_busy_and_with_a_busy_start() {
        assert!(matches!(
            status_check(false, true, None, false).status,
            crate::report::CheckStatus::Fail
        ));
        assert!(matches!(
            status_check(true, false, None, false).status,
            crate::report::CheckStatus::Fail
        ));
        assert!(matches!(
            status_check(true, true, Some(false), true).status,
            crate::report::CheckStatus::Fail
        ));
        assert!(matches!(
            status_check(true, true, Some(true), true).status,
            crate::report::CheckStatus::Pass
        ));
    }

    #[test]
    fn schema_validation_names_the_offending_path() {
        let schema = json!({"type": "object", "properties": {"echo": {"type": "object"}}, "required": ["echo"]});
        assert!(validate(&schema, &json!({"echo": {}})).is_none());
        let problem = validate(&schema, &json!({})).unwrap();
        assert!(problem.contains("required"), "{problem}");
    }

    #[test]
    fn the_agent_env_holds_no_secret() {
        let endpoints = SidecarEndpoints {
            host: "127.0.0.1".to_owned(),
            model_port: 15001,
            api_port: 15003,
        };
        let env = agent_env(&endpoints, &TaskId::generate());
        assert_eq!(env["DAIMYO_MODEL_BASE_URL"], "http://127.0.0.1:15001/v1");
        assert_eq!(env["DAIMYO_API_URL"], "http://127.0.0.1:15003");
        assert_eq!(env["DAIMYO_WORKSPACE"], "/workspace");
        assert_eq!(env["DAIMYO_CONFIG"], "/run/config/bundle.json");
        assert!(env["TRACEPARENT"].starts_with("00-"));
    }
}
