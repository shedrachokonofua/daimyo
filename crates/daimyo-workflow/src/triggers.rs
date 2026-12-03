//! The trigger consumer: events in, tasks, workflow runs and matches out (§12.3, W6).
//!
//! One durable pull consumer per org on `TRIGGERS-<org>` (the `daimyo.<org>.ext.>`
//! work queue) plus one on each of `TASKS-<org>` and `WORKFLOWS-<org>` evaluates
//! every `Agent` and `Workflow` trigger and every open `event_waits` row against
//! each message. Trigger and wait subjects match the NATS subject the message
//! arrived on, never the CloudEvent `subject` attribute: the attribute is a
//! resource path (`agents/<agent>/tasks/<id>`) the publisher chooses, so
//! matching it would let any publisher on the org's account fire any trigger.
//! A matching trigger starts a task or a workflow run with an
//! idempotency key derived from the CloudEvent id (the JetStream `Nats-Msg-Id`
//! publishers set, §12.2: `<event-id>/<agent>/<operation>` for tasks and
//! `<event-id>/<workflow>` for workflow runs), so a redelivered message starts
//! nothing twice (§20 recovery). A poison message (unparseable, or a trigger the
//! admission rejects permanently) is logged and acknowledged, so the queue keeps
//! moving; quota and database failures retry by leaving the message
//! unacknowledged. Commits happen before the ack.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::pull::Config as PullConfig;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy};
use daimyo_store::log_wake::LogWake;
use daimyo_store::{agents, orgs, workflows};
use daimyo_types::crd::{AgentSpec, WorkflowSpec};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures::StreamExt;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::WorkflowAdmission;
use crate::admission::AuthzSource;
use crate::engine::{WorkflowDeps, WorkflowEngine};
use crate::launcher::CreateTaskRequest;
use crate::view::StartWorkflow;

/// How often an idle consumer loop rescans for new orgs.
const POLL: Duration = Duration::from_millis(500);
/// Most messages one consumer fetch returns.
const BATCH: usize = 32;
/// How long a fetch waits for a full batch.
const FETCH_WAIT: Duration = Duration::from_secs(1);
/// Cap on redeliveries before JetStream quarantines a poison message.
const MAX_DELIVER: i64 = 10;
/// How long an unacknowledged message waits before redelivery.
const ACK_WAIT: Duration = Duration::from_secs(30);

/// The org's durable consumers: `(stream, durable name, filter, deliver)`.
///
/// The work queue of external events, and the task and workflow state
/// streams that `Agent`/`Workflow` triggers and `waitEvent` steps watch.
fn consumers(org: &OrgName) -> [(String, String, String, DeliverPolicy); 3] {
    [
        (
            format!("TRIGGERS-{org}"),
            format!("triggers-{org}"),
            format!("daimyo.{org}.ext.>"),
            DeliverPolicy::All,
        ),
        (
            format!("TASKS-{org}"),
            format!("state-triggers-{org}"),
            format!("daimyo.{org}.tasks.>"),
            DeliverPolicy::New,
        ),
        (
            format!("WORKFLOWS-{org}"),
            format!("state-triggers-{org}"),
            format!("daimyo.{org}.>"),
            DeliverPolicy::New,
        ),
    ]
}

/// Consumes trigger and state events and starts tasks and workflow runs for them (§12.3, W6).
pub struct TriggerConsumer {
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
    nats: daimyo_events::NatsRouter,
    backstop: Duration,
}

impl TriggerConsumer {
    /// A consumer over `deps`, authorizing workflow starts through `authz`.
    pub fn new(
        deps: Arc<WorkflowDeps>,
        authz: Arc<dyn AuthzSource>,
        nats: daimyo_events::NatsRouter,
    ) -> Self {
        Self {
            deps,
            authz,
            nats,
            backstop: Duration::from_secs(5),
        }
    }

    /// Sets the interval for refreshing the org inventory, not NATS pulls.
    pub fn with_backstop(mut self, backstop: Duration) -> Self {
        self.backstop = backstop;
        self
    }

    /// Runs the poll loop until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) {
        let this = Arc::new(self);
        let mut wake = LogWake::work(&this.deps.store, "triggers");
        let mut orgs = Vec::new();
        let mut refresh_at = tokio::time::Instant::now();
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            // Do not interrupt a broker round: an external publisher needs no DB wake.
            tokio::select! {
                biased;
                _ = wake.changed() => {
                    wake.drain();
                    refresh_at = tokio::time::Instant::now();
                },
                _ = std::future::ready(()) => {},
            }
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = this.round(&mut orgs, &mut refresh_at) => {}
            }
        }
    }

    /// One pass over every org the store knows: ensure consumers, pull, handle.
    async fn round(&self, known_orgs: &mut Vec<OrgName>, refresh_at: &mut tokio::time::Instant) {
        tokio::time::sleep(POLL).await;
        if tokio::time::Instant::now() >= *refresh_at
            && let Ok(mut tx) = self.deps.store.engine_tx().await
            && let Ok(rows) = orgs::list(&mut tx).await
        {
            *known_orgs = rows
                .into_iter()
                .filter_map(|row| row.org_id.parse().ok())
                .collect();
            *refresh_at = tokio::time::Instant::now() + self.backstop;
        }
        for org in known_orgs.iter() {
            if let Err(err) = self.poll_org(org).await {
                warn!(org = %org, error = %err, "trigger poll failed");
            }
        }
    }

    /// Pulls one batch from every stream of `org` and handles each message.
    ///
    /// Returns how many messages were fetched; tests poll this until the count
    /// they published is reached.
    pub async fn poll_org(&self, org: &OrgName) -> Result<usize, crate::error::TriggerError> {
        let js = self.nats.for_org(org);
        daimyo_events::ensure_streams(js, org)
            .await
            .map_err(|err| crate::error::TriggerError::Messaging(err.to_string()))?;
        let mut handled = 0;
        for (stream_name, durable, filter, deliver) in consumers(org) {
            let Ok(stream) = js.get_stream(&stream_name).await else {
                continue;
            };
            let config = PullConfig {
                name: Some(durable.clone()),
                durable_name: Some(durable.clone()),
                filter_subject: filter,
                deliver_policy: deliver,
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                max_deliver: MAX_DELIVER,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ..Default::default()
            };
            let consumer = match stream.get_or_create_consumer(&durable, config).await {
                Ok(consumer) => consumer,
                Err(err) => {
                    warn!(org = %org, stream = %stream_name, error = %err, "trigger consumer missing");
                    continue;
                }
            };
            handled += self.drain(org, consumer).await;
        }
        Ok(handled)
    }

    /// Messages the org's trigger consumers have not acknowledged yet, summed
    /// over its consumers: not yet delivered plus delivered and awaiting an
    /// ack (§15.4 `trigger_consumer_pending`). A consumer that does not exist
    /// yet counts as empty.
    pub async fn pending(nats: &daimyo_events::NatsRouter, org: &OrgName) -> u64 {
        let js = nats.for_org(org);
        let mut pending = 0;
        for (stream_name, durable, _, _) in consumers(org) {
            let Ok(stream) = js.get_stream(&stream_name).await else {
                continue;
            };
            if let Ok(info) = stream.consumer_info(&durable).await {
                pending += info.num_pending + info.num_ack_pending as u64;
            }
        }
        pending
    }

    /// Fetches and handles one batch from `consumer`.
    async fn drain(
        &self,
        org: &OrgName,
        consumer: async_nats::jetstream::consumer::PullConsumer,
    ) -> usize {
        let Ok(mut batch) = consumer
            .fetch()
            .max_messages(BATCH)
            .expires(FETCH_WAIT)
            .messages()
            .await
        else {
            return 0;
        };
        // The org's triggers are loaded once per batch and shared by the
        // messages in it.
        let triggers = self.load_triggers(org).await;
        let mut handled = 0;
        while let Some(message) = batch.next().await {
            let Ok(message) = message else {
                continue;
            };
            if self
                .handle(org, message.subject.as_str(), &message.payload, &triggers)
                .await
                && message.ack().await.is_err()
            {
                warn!(org = %org, "trigger ack failed; the message redelivers");
            }
            handled += 1;
        }
        handled
    }

    /// Loads the org's agent and workflow trigger sets for one batch.
    async fn load_triggers(&self, org: &OrgName) -> LoadedTriggers {
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return LoadedTriggers::default();
        };
        let agent_rows = agents::list(&mut tx, org.as_str())
            .await
            .unwrap_or_default();
        let workflow_rows = workflows::list_by_org(&mut tx, org.as_str())
            .await
            .unwrap_or_default();
        drop(tx);
        let mut loaded = LoadedTriggers::default();
        for row in agent_rows {
            let Ok(spec) = serde_json::from_value::<AgentSpec>(row.spec) else {
                continue;
            };
            if spec.triggers.is_empty() {
                continue;
            }
            let Ok(agent) = row.name.parse::<AgentName>() else {
                continue;
            };
            loaded.agents.push((agent, spec.project, spec.triggers));
        }
        for row in workflow_rows {
            let Ok(spec) = serde_json::from_value::<WorkflowSpec>(row.spec) else {
                continue;
            };
            if spec.triggers.is_empty() {
                continue;
            }
            loaded
                .workflows
                .push((row.name, spec.project, spec.triggers));
        }
        loaded
    }

    /// Handles one message that arrived on the NATS `subject`: triggers, then
    /// event waits. Returns whether to ack.
    async fn handle(
        &self,
        org: &OrgName,
        subject: &str,
        payload: &[u8],
        triggers: &LoadedTriggers,
    ) -> bool {
        let Ok(event) = serde_json::from_slice::<CloudEvent>(payload) else {
            warn!(org = %org, "trigger message is not a CloudEvent; acknowledged");
            return true;
        };
        let principal = Principal::Service {
            org: org.clone(),
            id: format!("trigger:{subject}"),
        };
        let poison = |err: &str| {
            warn!(org = %org, event = %event.id, error = %err, "trigger failed; acknowledged");
        };
        // Agent triggers first: a started task commits before the ack, so a
        // crash redelivers onto the same idempotency key (§20).
        for (agent, project, specs) in &triggers.agents {
            for trigger in specs {
                if !subject_matches(&trigger.subject, subject) {
                    continue;
                }
                match self
                    .agent_trigger(org, &principal, &event, agent, project, trigger)
                    .await
                {
                    Ok(()) => {}
                    Err(TriggerFailure::Retry) => return false,
                    Err(TriggerFailure::Drop(err)) => poison(&err),
                }
            }
        }
        // Workflow triggers next, with the message id keyed per workflow.
        let admission = WorkflowAdmission::new(self.deps.clone(), self.authz.clone());
        for (name, project, specs) in &triggers.workflows {
            for trigger in specs {
                if !subject_matches(&trigger.subject, subject) {
                    continue;
                }
                let input = match trigger_input(trigger, &event) {
                    Ok(input) => input,
                    Err(err) => {
                        poison(&err);
                        continue;
                    }
                };
                if !trigger_filter(&trigger.filter, &event) {
                    continue;
                }
                let start = admission
                    .start(
                        &principal,
                        StartWorkflow {
                            org: org.clone(),
                            project: project.clone(),
                            workflow: name.clone(),
                            input,
                            idempotency_key: Some(format!("{}/{name}", event.id)),
                            trigger: TriggerInfo::new(TriggerKind::Trigger, principal.sub()),
                        },
                    )
                    .await;
                match start {
                    Ok(view) => {
                        info!(org = %org, workflow = %name, run = %view.id, "workflow trigger started a workflow run")
                    }
                    Err(problem) if retryable(&problem) => return false,
                    Err(problem) => poison(&problem.detail.unwrap_or(problem.title)),
                }
            }
        }
        // Event waits last: a matched wait flags its workflow run, and the
        // match is idempotent, so redelivery is safe.
        let engine = WorkflowEngine::new(self.deps.clone());
        match engine.on_event(org, subject, &event).await {
            Ok(matched) => {
                if matched > 0 {
                    info!(org = %org, event = %event.id, matched, "event waits completed");
                }
            }
            Err(problem) => {
                poison(&problem.detail.clone().unwrap_or(problem.title.clone()));
                return false;
            }
        }
        true
    }

    /// Evaluates one agent trigger whose subject matched against `event`,
    /// starting a task on a match.
    async fn agent_trigger(
        &self,
        org: &OrgName,
        principal: &Principal,
        event: &CloudEvent,
        agent: &AgentName,
        project: &ProjectName,
        trigger: &daimyo_types::crd::TriggerSpec,
    ) -> Result<(), TriggerFailure> {
        if !trigger_filter(&trigger.filter, event) {
            return Ok(());
        }
        let input = trigger_input_agent(trigger, event)?;
        let operation = trigger.operation.to_string();
        let _: OperationName = operation.parse().map_err(|err| {
            TriggerFailure::Drop(format!("trigger names an invalid operation: {err}"))
        })?;
        match self
            .deps
            .tasks
            .start_task(
                principal,
                CreateTaskRequest {
                    memory: trigger.memory.clone(),
                    org: org.clone(),
                    project: project.clone(),
                    agent: agent.clone(),
                    operation: trigger.operation.clone(),
                    input,
                    endpoint: None,
                    idempotency_key: format!("{}/{agent}/{operation}", event.id),
                    trigger: TriggerInfo::new(TriggerKind::Trigger, principal.sub()),
                    model: None,
                    reasoning_effort: None,
                    deadline: None,
                },
            )
            .await
        {
            Ok(started) => {
                info!(org = %org, agent = %agent, task_id = %started.id, "agent trigger started a task");
                Ok(())
            }
            Err(problem) if retryable(&problem) => Err(TriggerFailure::Retry),
            Err(problem) => Err(TriggerFailure::Drop(
                problem.detail.unwrap_or(problem.title),
            )),
        }
    }
}

/// The agent and workflow triggers of one org, loaded once per batch.
#[derive(Default)]
struct LoadedTriggers {
    /// `(agent, project, triggers)` for every agent with triggers.
    agents: Vec<(AgentName, ProjectName, Vec<daimyo_types::crd::TriggerSpec>)>,
    /// `(workflow, project, triggers)` for every workflow with triggers.
    workflows: Vec<(String, ProjectName, Vec<daimyo_types::crd::WorkflowTrigger>)>,
}

/// Why one trigger could not start its task.
enum TriggerFailure {
    /// Quota or database failures: retry by leaving the message unacked.
    Retry,
    /// Permanent failures (denied, invalid input, unknown operation): log and ack.
    Drop(String),
}

/// Whether admission returned a transient failure worth a redelivery.
fn retryable(problem: &Problem) -> bool {
    matches!(
        problem.kind,
        ProblemKind::QuotaExceeded | ProblemKind::Unavailable
    )
}

/// Whether `pattern` (a NATS subject with `*`/`>` wildcards) matches `subject`.
fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut pattern = pattern.split('.').peekable();
    let mut subject = subject.split('.').peekable();
    loop {
        match (pattern.next(), subject.next()) {
            (Some(">"), _) => return true,
            (Some("*"), Some(_)) => {}
            (Some(want), Some(got)) if want == got => {}
            (None, None) => return true,
            (None, Some(_)) | (Some(_), None) => return false,
            (Some(_), Some(_)) => return false,
        }
        if pattern.peek().is_none() && subject.peek().is_some() {
            return false;
        }
    }
}

/// Evaluates a trigger's CEL filter (absent filters always match).
fn trigger_filter(filter: &Option<String>, event: &CloudEvent) -> bool {
    let Some(source) = filter else {
        return true;
    };
    let Ok(expr) = daimyo_expr::Expr::compile(source) else {
        warn!(filter = %source, "trigger filter does not compile; treated as no match");
        return false;
    };
    let scope = event_scope(event);
    match expr.eval_bool(&scope, "trigger.filter") {
        Ok(matched) => matched,
        Err(err) => {
            warn!(filter = %source, error = %err, "trigger filter failed; treated as no match");
            false
        }
    }
}

/// Evaluates an agent trigger's input expression (absent input is `{}`).
fn trigger_input_agent(
    trigger: &daimyo_types::crd::TriggerSpec,
    event: &CloudEvent,
) -> Result<Value, TriggerFailure> {
    let Some(source) = &trigger.input else {
        return Ok(Value::Object(Default::default()));
    };
    eval_input(source, event).map_err(TriggerFailure::Drop)
}

/// Evaluates a workflow trigger's input expression (absent input is `{}`).
fn trigger_input(
    trigger: &daimyo_types::crd::WorkflowTrigger,
    event: &CloudEvent,
) -> Result<Value, String> {
    let Some(source) = &trigger.input else {
        return Ok(Value::Object(Default::default()));
    };
    eval_input(source, event)
}

/// Evaluates one CEL input expression against the event.
fn eval_input(source: &str, event: &CloudEvent) -> Result<Value, String> {
    let expr = daimyo_expr::Expr::compile(source).map_err(|err| err.to_string())?;
    expr.eval(&event_scope(event), "trigger.input")
        .map_err(|err| err.to_string())
}

/// The CEL scope of an event: `event` is the CloudEvent as JSON (§11.1).
fn event_scope(event: &CloudEvent) -> daimyo_expr::Scope {
    daimyo_expr::Scope::new().with_event(serde_json::to_value(event).unwrap_or(Value::Null))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_subjects_match_nats_semantics() {
        assert!(subject_matches(
            "daimyo.seven30.ext.ci",
            "daimyo.seven30.ext.ci"
        ));
        assert!(subject_matches(
            "daimyo.seven30.ext.>",
            "daimyo.seven30.ext.ci"
        ));
        assert!(subject_matches("daimyo.*.ext.ci", "daimyo.seven30.ext.ci"));
        assert!(!subject_matches(
            "daimyo.seven30.ext.ci",
            "daimyo.seven30.ext.gitlab"
        ));
        assert!(!subject_matches("daimyo.*.ext", "daimyo.seven30.ext.ci"));
        assert!(!subject_matches(
            "daimyo.seven30.ext",
            "daimyo.seven30.ext.ci"
        ));
        assert!(!subject_matches(
            "other.seven30.ext.ci",
            "daimyo.seven30.ext.ci"
        ));
    }

    #[test]
    fn absent_filters_match_and_bad_filters_do_not() {
        let event = CloudEvent::new(
            "/orgs/seven30/projects/siege",
            "daimyo.seven30.ext.ci",
            "daimyo.ext.v1",
            0,
            serde_json::json!({"status": "smoke_passed"}),
        );
        assert!(trigger_filter(&None, &event));
        assert!(trigger_filter(
            &Some("event.data.status == \"smoke_passed\"".to_owned()),
            &event
        ));
        assert!(!trigger_filter(
            &Some("event.data.status == \"failed\"".to_owned()),
            &event
        ));
        assert!(!trigger_filter(&Some("event.data.".to_owned()), &event));
    }
}
