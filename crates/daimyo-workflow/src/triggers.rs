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
use chrono::Utc;
use daimyo_store::log_wake::LogWake;
use daimyo_store::workflow_trigger_batches::{self, EnqueueTriggerBatch};
use daimyo_store::{idempotency, orgs, trigger_failures};
use daimyo_types::crd::{
    AgentSpec, MAX_BATCH_MAX_EVENTS, TriggerOverlap, WorkflowSpec, WorkflowTrigger,
};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures::StreamExt;
use serde_json::{Value, json};
use sqlx::Acquire;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::WorkflowAdmission;
use crate::admission::{AdmissionEvidence, AuthzSource, StartAdmissionOutcome, TriggerKeyPolicy};
use crate::engine::{WorkflowDeps, WorkflowEngine};
use crate::launcher::{
    CreateTaskRequest, SessionTurnOutcome, SessionTurnRequest, SwarmTriggerRequest,
};
use crate::view::StartWorkflow;

/// How often an idle consumer loop rescans for new orgs.
const POLL: Duration = Duration::from_millis(500);
/// Most messages one consumer fetch returns.
const BATCH: usize = 32;
/// How long a pull on an empty stream waits for a message.
const FETCH_WAIT: Duration = Duration::from_secs(1);
/// No cap: JetStream drops a message past it without a word.
const MAX_DELIVER: i64 = -1;
/// From this delivery on, a failing event is recorded in `trigger_failures`
/// and waits [`SLOWER`] times as long for the next one.
const REPORT_AFTER: i64 = 10;
/// Factor on `ack_wait` between the deliveries of a recorded event.
const SLOWER: u32 = 10;
/// How long a postponed batch waits for its next flush.
const BATCH_RETRY: chrono::Duration = chrono::Duration::milliseconds(500);
/// Idempotency scope of `<event>/<workflow>/<trigger index>`: the batch the
/// event was added to.
const BATCHED_SCOPE: &str = "workflow_trigger_batches";
/// How long an unacknowledged message waits before redelivery.
const ACK_WAIT: Duration = Duration::from_secs(30);

/// The org's durable consumers: `(stream, durable name, filter, deliver)`.
///
/// The work queue of external events, and the task and workflow state
/// streams that `Agent`/`Workflow` triggers and `waitEvent` steps watch.
fn consumers(org: &OrgName) -> [(String, String, String, DeliverPolicy); 4] {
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
            format!("TASKS-{org}"),
            format!("swarm-triggers-{org}"),
            format!("daimyo.{org}.swarms.>"),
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
///
/// Keyed workflow triggers (`WorkflowTrigger.key`) enforce per-key overlap and
/// cooldown policies atomically at admission time:
/// - If a key is within its `cooldown` window, or if a run for the same key is
///   still active and `onOverlap` is `skip` (the default), the duplicate event
///   is logged and acknowledged so the queue keeps moving.
/// - If a run for the same key is still active and `onOverlap` is `queue`, the
///   message is left unacknowledged so JetStream redelivers it after `ack_wait`
///   for retry once the active run reaches a terminal state.
pub struct TriggerConsumer {
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
    nats: daimyo_events::NatsRouter,
    backstop: Duration,
    fetch_wait: Duration,
    ack_wait: Duration,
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
            fetch_wait: FETCH_WAIT,
            ack_wait: ACK_WAIT,
        }
    }

    /// Sets the interval for refreshing the org inventory, not NATS pulls.
    pub fn with_backstop(mut self, backstop: Duration) -> Self {
        self.backstop = backstop;
        self
    }

    /// Bounds the wait for messages on each empty pull, independently of
    /// the deadline to acknowledge a message already delivered.
    pub fn with_fetch_wait(mut self, fetch_wait: Duration) -> Self {
        self.fetch_wait = fetch_wait;
        self
    }

    /// Sets the JetStream `ack_wait` used when creating pull consumers (tests
    /// use a short wait to verify redelivery of `onOverlap: queue` messages).
    pub fn with_ack_wait(mut self, ack_wait: Duration) -> Self {
        self.ack_wait = ack_wait;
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

    /// Pulls one batch from every stream of `org`, handles each message, and
    /// flushes any due trigger batches for `org`.
    ///
    /// Returns how many messages were fetched; tests poll this until the count
    /// they published is reached.
    pub async fn poll_org(&self, org: &OrgName) -> Result<usize, crate::error::TriggerError> {
        let js = self.nats.for_org(org);
        self.nats
            .ensure_streams(org)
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
                ack_wait: self.ack_wait,
                max_deliver: MAX_DELIVER,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ..Default::default()
            };
            let consumer = match stream
                .get_or_create_consumer(&durable, config.clone())
                .await
            {
                // An older release created it with a cap.
                Ok(consumer) if consumer.cached_info().config.max_deliver != MAX_DELIVER => {
                    match stream.create_consumer(config).await {
                        Ok(consumer) => consumer,
                        Err(err) => {
                            warn!(org = %org, stream = %stream_name, error = %err, "trigger consumer not updated");
                            consumer
                        }
                    }
                }
                Ok(consumer) => consumer,
                Err(err) => {
                    warn!(org = %org, stream = %stream_name, error = %err, "trigger consumer missing");
                    continue;
                }
            };
            handled += self.drain(org, consumer).await;
        }
        if let Err(err) = self.flush_due_batches(org).await {
            warn!(org = %org, error = %err, "trigger batch flush failed");
        }
        Ok(handled)
    }

    /// Flushes due durable trigger batches for `org` (batches whose
    /// `flush_at <= now` or whose `event_count` reached `batchMaxEvents`).
    ///
    /// Multi-replica safe: each batch is locked with `FOR UPDATE SKIP LOCKED`
    /// and deleted in the transaction that stores its run. Returns the number
    /// of workflow runs started.
    pub async fn flush_due_batches(
        &self,
        org: &OrgName,
    ) -> Result<usize, crate::error::TriggerError> {
        let store =
            |err: daimyo_store::StoreError| crate::error::TriggerError::Store(err.to_string());
        let triggers = self.load_triggers(org).await.map_err(store)?;
        self.flush_due_batches_with(org, &triggers)
            .await
            .map_err(store)
    }

    async fn flush_due_batches_with(
        &self,
        org: &OrgName,
        triggers: &LoadedTriggers,
    ) -> daimyo_store::Result<usize> {
        let due = {
            let mut tx = self.deps.store.engine_tx().await?;
            workflow_trigger_batches::due_trigger_batches(
                &mut tx,
                org.as_str(),
                Utc::now(),
                MAX_BATCH_MAX_EVENTS as i32,
                BATCH as i64,
            )
            .await?
        };
        let mut started = 0;
        for (batch, workflow, trigger_index) in due {
            match self
                .flush_batch(org, triggers, &batch, &workflow, trigger_index)
                .await
            {
                Ok(true) => started += 1,
                Ok(false) => {}
                Err(err) => {
                    warn!(org = %org, %workflow, %batch, error = %err, "trigger batch not flushed; it stays stored");
                }
            }
        }
        Ok(started)
    }

    /// Settles one due batch in one transaction: its run is stored and the
    /// batch deleted, or it is postponed. An error leaves it as it was.
    /// Returns whether a run started.
    async fn flush_batch(
        &self,
        org: &OrgName,
        triggers: &LoadedTriggers,
        batch: &str,
        workflow: &str,
        trigger_index: i32,
    ) -> daimyo_store::Result<bool> {
        let found = triggers
            .workflows
            .iter()
            .find(|(name, _, _)| name == workflow)
            .and_then(|(_, project, specs)| Some((project, specs.get(trigger_index as usize)?)));
        let admission = WorkflowAdmission::new(self.deps.clone(), self.authz.clone());
        // Before the claim: it may need a connection of its own.
        let allowed = match found {
            Some((project, trigger)) => {
                let principal = batch_principal(org, trigger);
                admission
                    .authorize_start(&principal, org, project, workflow)
                    .await
            }
            None => Ok(()),
        };
        let mut tx = self.deps.store.engine_tx().await?;
        let Some(row) = workflow_trigger_batches::claim_trigger_batch(
            &mut tx,
            batch,
            Utc::now(),
            MAX_BATCH_MAX_EVENTS as i32,
        )
        .await?
        else {
            return Ok(false);
        };
        let events = row.event_count;
        let settled = match (found, allowed) {
            (None, _) => Settled::Drop("the trigger no longer exists".to_owned()),
            (_, Err(problem)) => Settled::refused(problem),
            (Some((project, trigger)), Ok(())) => {
                // A savepoint: a failed start must not take the claim with it.
                let mut start = tx.begin().await?;
                let settled =
                    start_batch(&admission, &mut start, org, project, trigger, &row).await;
                if matches!(settled, Settled::Started(_)) {
                    start.commit().await?;
                } else {
                    start.rollback().await?;
                }
                settled
            }
        };
        if matches!(settled, Settled::Postpone(_)) {
            let until = Utc::now() + BATCH_RETRY;
            workflow_trigger_batches::postpone_trigger_batch(&mut tx, batch, until).await?;
        } else {
            workflow_trigger_batches::delete_trigger_batch(&mut tx, batch).await?;
        }
        tx.commit().await?;
        match &settled {
            Settled::Started(run) => {
                info!(org = %org, %workflow, %batch, events, %run, "batched workflow trigger started a workflow run")
            }
            Settled::Skip(reason) => {
                info!(org = %org, %workflow, %batch, events, %reason, "batched workflow trigger skipped")
            }
            Settled::Postpone(reason) => {
                info!(org = %org, %workflow, %batch, events, %reason, "batched workflow trigger postponed")
            }
            Settled::Drop(reason) => {
                warn!(org = %org, %workflow, %batch, events, error = %reason, "batched workflow trigger failed; batch dropped")
            }
        }
        Ok(matches!(settled, Settled::Started(_)))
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
        // The org's triggers are loaded once per batch and shared by the
        // messages in it. They come before the fetch: while they cannot be
        // read, the messages stay in the stream and spend none of their
        // `MAX_DELIVER` deliveries. The next round tries again.
        let triggers = match self.load_triggers(org).await {
            Ok(triggers) => triggers,
            Err(err) => {
                warn!(org = %org, error = %err, "triggers not read; events stay queued");
                return 0;
            }
        };
        let Ok(mut batch) = consumer
            .fetch()
            .max_messages(BATCH)
            .expires(self.fetch_wait)
            .messages()
            .await
        else {
            return 0;
        };
        let mut handled = 0;
        while let Some(message) = batch.next().await {
            let Ok(message) = message else {
                continue;
            };
            let handling = self
                .handle(org, message.subject.as_str(), &message.payload, &triggers)
                .await;
            self.settle(org, &message, handling).await;
            handled += 1;
        }
        handled
    }

    /// Acknowledges a handled message and leaves any other for redelivery. One
    /// that keeps failing is recorded with its reason, never given up.
    async fn settle(
        &self,
        org: &OrgName,
        message: &async_nats::jetstream::Message,
        handling: Handling,
    ) {
        let info = message
            .info()
            .ok()
            .filter(|info| info.delivered >= REPORT_AFTER);
        let reason = match handling {
            // Not a failure: `onOverlap: queue` waits for the active run.
            Handling::Wait => return,
            Handling::Done => {
                // First, so that a record never outlives its event's success.
                if let Some(info) = info
                    && let Err(err) = self.clear_failure(org, &info).await
                {
                    warn!(org = %org, error = %err, "trigger failure not cleared; the message redelivers");
                    return;
                }
                if message.ack().await.is_err() {
                    warn!(org = %org, "trigger ack failed; the message redelivers");
                }
                return;
            }
            Handling::Retry(reason) => reason,
        };
        let Some(info) = info else {
            warn!(org = %org, subject = %message.subject, %reason, "trigger event not handled; the message redelivers");
            return;
        };
        warn!(
            org = %org, subject = %message.subject, stream = info.stream,
            sequence = info.stream_sequence, deliveries = info.delivered, %reason,
            "trigger event keeps failing; still retried"
        );
        if let Err(err) = self.record_failure(org, message, &info, &reason).await {
            warn!(org = %org, error = %err, "trigger failure not recorded");
        }
        let later = async_nats::jetstream::AckKind::Nak(Some(self.ack_wait * SLOWER));
        if message.ack_with(later).await.is_err() {
            warn!(org = %org, "trigger delay not set; the message redelivers sooner");
        }
    }

    async fn record_failure(
        &self,
        org: &OrgName,
        message: &async_nats::jetstream::Message,
        info: &async_nats::jetstream::message::Info<'_>,
        reason: &str,
    ) -> daimyo_store::Result<()> {
        let event = serde_json::from_slice(&message.payload).unwrap_or(Value::Null);
        let mut tx = self.deps.store.engine_tx().await?;
        trigger_failures::record(
            &mut tx,
            &trigger_failures::Failure {
                org: org.as_str(),
                stream: info.stream,
                sequence: info.stream_sequence as i64,
                subject: message.subject.as_str(),
                event: &event,
                reason,
                deliveries: info.delivered,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn clear_failure(
        &self,
        org: &OrgName,
        info: &async_nats::jetstream::message::Info<'_>,
    ) -> daimyo_store::Result<()> {
        let mut tx = self.deps.store.engine_tx().await?;
        trigger_failures::clear(
            &mut tx,
            org.as_str(),
            info.stream,
            info.stream_sequence as i64,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Loads the org's agent and workflow trigger sets for one batch.
    ///
    /// A failure is never an empty set: an event no trigger matches is
    /// acknowledged and gone.
    async fn load_triggers(&self, org: &OrgName) -> daimyo_store::Result<LoadedTriggers> {
        // Most definitions have no event triggers. Read only those that do,
        // preserving each kind's name order and full typed spec validation.
        let mut conn = self.deps.store.engine_conn().await?;
        let sources = sqlx::query_as::<_, (bool, String, Value)>(
            "SELECT true, name, spec FROM agents
             WHERE org_id = $1 AND spec->'triggers'->0 IS NOT NULL
             UNION ALL
             SELECT false, name, spec FROM workflows
             WHERE org_id = $1 AND spec->'triggers'->0 IS NOT NULL
             ORDER BY name",
        )
        .bind(org.as_str())
        .fetch_all(&mut *conn)
        .await?;
        let machines =
            daimyo_store::machine_triggers::active_nats_all(&mut conn, org.as_str()).await?;
        drop(conn);
        let mut loaded = LoadedTriggers {
            machines,
            ..LoadedTriggers::default()
        };
        for (is_agent, name, spec) in sources {
            if is_agent {
                if let (Ok(agent), Ok(spec)) =
                    (name.parse(), serde_json::from_value::<AgentSpec>(spec))
                {
                    loaded.agents.push((agent, spec.project, spec.triggers));
                }
            } else if let Ok(spec) = serde_json::from_value::<WorkflowSpec>(spec) {
                loaded.workflows.push((name, spec.project, spec.triggers));
            }
        }
        Ok(loaded)
    }

    /// Handles one message that arrived on the NATS `subject`: triggers, then
    /// event waits.
    async fn handle(
        &self,
        org: &OrgName,
        subject: &str,
        payload: &[u8],
        triggers: &LoadedTriggers,
    ) -> Handling {
        let Ok(event) = serde_json::from_slice::<CloudEvent>(payload) else {
            warn!(org = %org, "trigger message is not a CloudEvent; acknowledged");
            return Handling::Done;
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
                if !trigger
                    .nats_subject()
                    .is_some_and(|pat| subject_matches(pat, subject))
                {
                    continue;
                }
                match self
                    .agent_trigger(org, &principal, &event, agent, project, trigger)
                    .await
                {
                    Ok(()) => {}
                    Err(TriggerFailure::Retry(reason)) => return Handling::Retry(reason),
                    Err(TriggerFailure::Drop(err)) => poison(&err),
                }
            }
        }
        // Workflow triggers next, with the message id keyed per workflow.
        let admission = WorkflowAdmission::new(self.deps.clone(), self.authz.clone());
        let mut flush_now = false;
        for (name, project, specs) in &triggers.workflows {
            for (trigger_index, trigger) in specs.iter().enumerate() {
                if !trigger
                    .nats_subject()
                    .is_some_and(|pat| subject_matches(pat, subject))
                {
                    continue;
                }
                if !trigger_filter(&trigger.filter, &event) {
                    continue;
                }
                if let Some(batch_window) = trigger.batch_window {
                    let batch_key = match trigger_key(trigger, &event) {
                        Ok(Some(policy)) => policy.key,
                        Ok(None) => "default".to_owned(),
                        Err(err) => {
                            poison(&err);
                            continue;
                        }
                    };
                    let event_json = match serde_json::to_value(&event) {
                        Ok(val) => val,
                        Err(err) => {
                            poison(&err.to_string());
                            continue;
                        }
                    };
                    let max_events = trigger.max_batch_events();
                    let now = Utc::now();
                    let flush_at = now + batch_window.to_time_delta();
                    let batch_id = ulid::Ulid::generate().to_string();
                    let mut tx = match self.deps.store.engine_tx().await {
                        Ok(tx) => tx,
                        Err(err) => return Handling::Retry(format!("trigger batch: {err}")),
                    };
                    // A redelivered event is already in a batch, which may have
                    // started its run and be gone.
                    let once = format!("{}/{name}/{trigger_index}", event.id);
                    match idempotency::get(&mut tx, org.as_str(), BATCHED_SCOPE, &once).await {
                        Ok(None) => {}
                        Ok(Some(_)) => continue,
                        Err(err) => return Handling::Retry(format!("trigger batch: {err}")),
                    }
                    let row = match workflow_trigger_batches::enqueue_trigger_batch(
                        &mut tx,
                        &EnqueueTriggerBatch {
                            id: &batch_id,
                            org: org.as_str(),
                            workflow: name,
                            project: project.as_str(),
                            trigger_index: trigger_index as i32,
                            trigger_key: &batch_key,
                            event: &event_json,
                            now,
                            flush_at,
                            max_events: max_events as i32,
                        },
                    )
                    .await
                    {
                        Ok(row) => row,
                        Err(err) => return Handling::Retry(format!("trigger batch: {err}")),
                    };
                    if let Err(err) =
                        idempotency::insert(&mut tx, org.as_str(), BATCHED_SCOPE, &once, &row.id)
                            .await
                    {
                        return Handling::Retry(format!("trigger batch: {err}"));
                    }
                    if let Err(err) = tx.commit().await {
                        return Handling::Retry(format!("trigger batch: {err}"));
                    }
                    if row.event_count as u32 >= max_events {
                        flush_now = true;
                    }
                    continue;
                }
                let input = match trigger_input(trigger, &event) {
                    Ok(input) => input,
                    Err(err) => {
                        poison(&err);
                        continue;
                    }
                };
                let key_policy = match trigger_key(trigger, &event) {
                    Ok(policy) => policy,
                    Err(err) => {
                        poison(&err);
                        continue;
                    }
                };
                let start = admission
                    .start_with_trigger_key_detailed(
                        &principal,
                        StartWorkflow {
                            org: org.clone(),
                            project: project.clone(),
                            workflow: name.clone(),
                            input,
                            idempotency_key: Some(format!("{}/{name}", event.id)),
                            trigger: TriggerInfo::new(TriggerKind::Trigger, principal.sub()),
                        },
                        key_policy,
                    )
                    .await;
                match start {
                    Ok(StartAdmissionOutcome::Started { view, admission }) => match admission {
                        Some(AdmissionEvidence {
                            admitted_at,
                            deadline: Some(deadline),
                        }) => {
                            let admitted_at =
                                admitted_at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
                            let deadline =
                                deadline.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
                            info!(
                                org = %org,
                                project = %view.project,
                                workflow = %name,
                                generation = view.generation,
                                run = %view.id,
                                new_admission = true,
                                admitted_at = admitted_at.as_str(),
                                deadline = deadline.as_str(),
                                "workflow trigger started a workflow run"
                            );
                        }
                        Some(AdmissionEvidence {
                            admitted_at,
                            deadline: None,
                        }) => {
                            let admitted_at =
                                admitted_at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
                            info!(
                                org = %org,
                                project = %view.project,
                                workflow = %name,
                                generation = view.generation,
                                run = %view.id,
                                new_admission = true,
                                admitted_at = admitted_at.as_str(),
                                "workflow trigger started a workflow run"
                            );
                        }
                        None => {
                            info!(
                                org = %org,
                                project = %view.project,
                                workflow = %name,
                                generation = view.generation,
                                run = %view.id,
                                new_admission = false,
                                "workflow trigger started a workflow run"
                            );
                        }
                    },
                    Ok(StartAdmissionOutcome::InCooldown { cooldown_until }) => {
                        info!(
                            org = %org,
                            workflow = %name,
                            event = %event.id,
                            %cooldown_until,
                            "workflow trigger skipped: trigger key is in cooldown"
                        );
                    }
                    Ok(StartAdmissionOutcome::ActiveOverlap { active_run_id }) => {
                        match trigger.on_overlap.unwrap_or_default() {
                            TriggerOverlap::Signal | TriggerOverlap::Skip => {
                                info!(
                                    org = %org,
                                    workflow = %name,
                                    event = %event.id,
                                    active_run = %active_run_id,
                                    "workflow trigger skipped: active run overlaps trigger key"
                                );
                            }
                            TriggerOverlap::Defer | TriggerOverlap::Queue => {
                                info!(
                                    org = %org,
                                    workflow = %name,
                                    event = %event.id,
                                    active_run = %active_run_id,
                                    "workflow trigger deferred: active run overlaps trigger key; leaving message unacked"
                                );
                                return Handling::Wait;
                            }
                        }
                    }
                    Err(problem) if retryable(&problem) => {
                        return Handling::Retry(format!("workflow {name}: {}", detail(problem)));
                    }
                    Err(problem) => poison(&problem.detail.unwrap_or(problem.title)),
                }
            }
        }
        if flush_now && let Err(err) = self.flush_due_batches_with(org, triggers).await {
            warn!(org = %org, error = %err, "early trigger batch flush failed");
        }
        // Machine subscriptions: an `external` inbox item per match, once per
        // (subscription, event id), committed before the ack.
        if let Err(err) = self
            .deliver_to_machines(org, subject, &event, triggers)
            .await
        {
            return Handling::Retry(format!("machine subscriptions: {err}"));
        }
        // Runtime NATS event_subscriptions (H17): fan out matching occurrences
        // with durable delivery deduplication before acknowledging JetStream.
        if let Err(err) = self
            .deliver_to_event_subscriptions(org, subject, &event)
            .await
        {
            return Handling::Retry(format!("runtime nats subscriptions: {err}"));
        }
        // Event waits and running `swarm` steps last: matches flag their
        // workflow runs idempotently, so redelivery is safe.
        let engine = WorkflowEngine::new(self.deps.clone());
        match engine.on_event(org, subject, &event).await {
            Ok(matched) => {
                if matched > 0 {
                    info!(org = %org, event = %event.id, matched, "event waits completed");
                }
            }
            Err(problem) => {
                return Handling::Retry(format!("event waits: {}", detail(problem)));
            }
        }
        if subject.starts_with(&format!("daimyo.{org}.swarms."))
            && let Some(swarm_id) = swarm_wake_id(&event)
        {
            match engine.on_swarm_event(swarm_id).await {
                Ok(woken) => {
                    if woken > 0 {
                        info!(org = %org, swarm = %swarm_id, woken, "swarm event woke workflow runs");
                    }
                }
                Err(problem) => {
                    return Handling::Retry(format!("swarm steps: {}", detail(problem)));
                }
            }
        }
        Handling::Done
    }

    /// Delivers `event` into every subscribed machine whose subject matches
    /// and whose filter passes (INV-TRIG-1). Fails only when the
    /// database does; a filter error skips that subscription only.
    async fn deliver_to_machines(
        &self,
        org: &OrgName,
        subject: &str,
        event: &CloudEvent,
        triggers: &LoadedTriggers,
    ) -> daimyo_store::Result<()> {
        let candidates: Vec<_> = triggers
            .machines
            .iter()
            .filter(|s| subject_matches(&s.subject, subject))
            .collect();
        if candidates.is_empty() {
            return Ok(());
        }
        let event_json = serde_json::to_value(event).unwrap_or(Value::Null);
        let mut tx = self.deps.store.engine_tx().await?;
        for sub in candidates {
            let (data, input) =
                match daimyo_store::machine_triggers::scope_of(&mut tx, &sub.instance_id).await? {
                    Some(scope) => scope,
                    None => continue,
                };
            match daimyo_machine::triggers::matches(
                sub.filter.as_deref(),
                &event_json,
                &data,
                &input,
            ) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(err) => {
                    warn!(org = %org, instance = %sub.instance_id, subscription = %sub.name,
                          error = %err, "machine trigger filter failed; not delivered");
                    continue;
                }
            }
            let hop = event_json
                .get("data")
                .and_then(|d| d.get("hop"))
                .and_then(Value::as_i64)
                .unwrap_or(0) as i32;
            if hop >= crate::observation::MAX_CAUSAL_HOP {
                warn!(org = %org, instance = %sub.instance_id, subscription = %sub.name,
                      hop, "machine trigger dropped: causal hop limit exceeded");
                continue;
            }
            let item = daimyo_store::machines::NewItem {
                id: ulid::Ulid::generate().to_string(),
                kind: daimyo_types::machine::EventKind::External
                    .as_str()
                    .to_owned(),
                name: Some(sub.name.clone()),
                payload: daimyo_machine::triggers::payload(&sub.name, subject, &event_json),
                author_kind: daimyo_types::machine::AuthorKind::Service
                    .as_str()
                    .to_owned(),
                trust: "external".to_owned(),
                sender: Some(format!("trigger:{subject}")),
                hop: hop + 1,
                dedupe_key: Some(daimyo_machine::triggers::dedupe_key(&sub.name, &event.id)),
            };
            daimyo_store::machines::deliver(&mut tx, &sub.instance_id, org.as_str(), &item).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Enqueues a live NATS event on `subject` into matching active/degraded
    /// `event_subscriptions` rows with `source.kind == "nats"` as durable
    /// `pending` intents drained by `ObservationRunner` (C-1, H-2, H-3, H-4).
    ///
    /// Isolates per-subscription filter/input errors so one bad subscription
    /// never blocks other subscriptions, `event_waits`, or swarm wakes, and
    /// routes policy (`cooldown`, `activeHours`, `check`, budgets), `workflow`
    /// targets, machine reauthorization, and retries through one engine.
    async fn deliver_to_event_subscriptions(
        &self,
        org: &OrgName,
        subject: &str,
        event: &CloudEvent,
    ) -> Result<(), String> {
        let subs = {
            let mut conn = self
                .deps
                .store
                .engine_conn()
                .await
                .map_err(|e| e.to_string())?;
            daimyo_store::event_subscriptions::list_active_nats_for_org(&mut conn, org.as_str())
                .await
                .map_err(|e| e.to_string())?
        };
        if subs.is_empty() {
            return Ok(());
        }
        let ev_json = serde_json::to_value(event).unwrap_or(Value::Null);
        let hop = ev_json
            .get("data")
            .and_then(|d| d.get("hop"))
            .and_then(Value::as_i64)
            .unwrap_or(0) as i32;
        if hop >= crate::observation::MAX_CAUSAL_HOP {
            return Ok(());
        }
        for sub in subs {
            let Some(pat) = sub.source.get("subject").and_then(Value::as_str) else {
                continue;
            };
            if !subject_matches(pat, subject) {
                continue;
            }
            let target_kind = sub.target_kind.as_str();
            let is_machine = matches!(target_kind, "session_machine" | "swarm_machine");
            // Track inactivity progress/terminal signals on matching NATS events
            // BEFORE filter suppression so healthy busy NATS sources never false-escalate (N-6).
            if let Some(ref pol_val) = sub.policy
                && let Ok(policy) = serde_json::from_value::<
                    daimyo_types::trigger_source::HeartbeatPolicy,
                >(pol_val.clone())
                && let Some(inact) = &policy.inactivity
                && sub.inactivity_state != "terminal"
            {
                let self_sender = format!("observations/{}", sub.id);
                if inact.progress.is_terminal(event) {
                    if let Ok(mut conn) = self.deps.store.engine_conn().await {
                        let _ = sqlx::query(
                            "UPDATE event_subscriptions \
                             SET inactivity_state = 'terminal', inactivity_deadline_at = NULL, \
                                 active_incident_key = NULL, updated_at = now() \
                             WHERE id = $1 AND inactivity_state <> 'terminal'",
                        )
                        .bind(&sub.id)
                        .execute(&mut *conn)
                        .await;
                    }
                } else if crate::observation::is_qualifying_progress(
                    &inact.progress,
                    event,
                    Some(subject),
                    Some(&self_sender),
                ) {
                    let deadline = event.time + inact.threshold.to_time_delta();
                    if let Ok(mut conn) = self.deps.store.engine_conn().await {
                        let _ = sqlx::query(
                            "UPDATE event_subscriptions \
                             SET last_progress_at = GREATEST(COALESCE(last_progress_at, $2), $2), \
                                 inactivity_deadline_at = GREATEST(COALESCE(inactivity_deadline_at, $3), $3), \
                                 inactivity_state = 'armed', active_incident_key = NULL, \
                                 updated_at = now() \
                             WHERE id = $1 AND inactivity_state <> 'terminal'",
                        )
                        .bind(&sub.id)
                        .bind(event.time)
                        .bind(deadline)
                        .execute(&mut *conn)
                        .await;
                    }
                }
            }
            if let Some(filter) = &sub.filter {
                let mut scope = daimyo_expr::Scope::new().with_event(ev_json.clone());
                if is_machine
                    && let Some(inst_id) = sub.target_ref.get("instanceId").and_then(Value::as_str)
                    && let Ok(mut conn) = self.deps.store.engine_conn().await
                    && let Ok(Some((data, input))) =
                        daimyo_store::machine_triggers::scope_of(&mut conn, inst_id).await
                {
                    scope.add("data", data);
                    scope.add("input", input);
                }
                match daimyo_expr::Expr::compile(filter)
                    .and_then(|e| e.eval_bool(&scope, "subscription.filter"))
                {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(err) => {
                        warn!(
                            org = %org,
                            subscription = %sub.id,
                            error = %err,
                            "runtime NATS subscription filter error; recording and continuing"
                        );
                        if let Ok(mut conn) = self.deps.store.engine_conn().await {
                            let _ = daimyo_store::event_subscriptions::record_delivery_once(
                                &mut conn,
                                &sub.org_id,
                                &sub.id,
                                sub.generation,
                                &format!("nats:{pat}"),
                                &event.id,
                                event.time,
                                "suppressed_filter",
                                Some(&format!("filter error: {err}")),
                                None,
                            )
                            .await;
                        }
                        continue;
                    }
                }
            }
            let input = if let Some(expr_src) = &sub.input_expr {
                match daimyo_expr::Expr::compile(expr_src).and_then(|e| {
                    let scope = daimyo_expr::Scope::new().with_event(ev_json.clone());
                    e.eval(&scope, "subscription.input")
                }) {
                    Ok(v) => v,
                    Err(err) => {
                        warn!(
                            org = %org,
                            subscription = %sub.id,
                            error = %err,
                            "runtime NATS subscription inputExpr error; recording and continuing"
                        );
                        if let Ok(mut conn) = self.deps.store.engine_conn().await {
                            let _ = daimyo_store::event_subscriptions::record_delivery_once(
                                &mut conn,
                                &sub.org_id,
                                &sub.id,
                                sub.generation,
                                &format!("nats:{pat}"),
                                &event.id,
                                event.time,
                                "failed",
                                Some(&format!("inputExpr error: {err}")),
                                None,
                            )
                            .await;
                        }
                        continue;
                    }
                }
            } else {
                ev_json.clone()
            };
            let source_key = format!("nats:{pat}");
            let payload = json!({
                "subject": subject,
                "event": ev_json,
                "input": input,
            });
            // Reload once if the subscription's generation changed mid-delivery
            // so concurrent edits never silently drop an event.
            let mut active_gen = sub.generation;
            for attempt in 0..2 {
                let mut tx = self
                    .deps
                    .store
                    .engine_tx()
                    .await
                    .map_err(|e| e.to_string())?;
                if !daimyo_store::event_subscriptions::is_fenced_live(&mut tx, &sub.id, active_gen)
                    .await
                    .map_err(|e| e.to_string())?
                {
                    if attempt == 0
                        && let Some(reloaded) =
                            daimyo_store::event_subscriptions::get(&mut tx, &sub.id)
                                .await
                                .map_err(|e| e.to_string())?
                        && matches!(reloaded.status.as_str(), "active" | "degraded")
                        && reloaded
                            .source
                            .get("subject")
                            .and_then(Value::as_str)
                            .is_some_and(|p| subject_matches(p, subject))
                    {
                        active_gen = reloaded.generation;
                        tx.commit().await.map_err(|e| e.to_string())?;
                        continue;
                    }
                    break;
                }
                let inserted = daimyo_store::event_subscriptions::record_pending_delivery(
                    &mut tx,
                    &sub.org_id,
                    &sub.id,
                    active_gen,
                    &source_key,
                    &event.id,
                    event.time,
                    "delivered",
                    &payload,
                )
                .await
                .map_err(|e| e.to_string())?;
                if inserted.is_some() {
                    let _ = daimyo_store::log_wake::notify_work(&mut tx, "observations").await;
                }
                tx.commit().await.map_err(|e| e.to_string())?;
                break;
            }
        }
        Ok(())
    }

    /// Evaluates one agent trigger whose subject matched against `event`,
    /// starting a task, keyed session turn, or swarm post on a match.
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
        if let Some(session_target) = &trigger.session {
            let key = eval_string_expr(&session_target.key, event, "trigger.session.key")
                .map_err(TriggerFailure::Drop)?;
            daimyo_types::session::validate_session_key(&key).map_err(TriggerFailure::Drop)?;
            // Converge separate triggers targeting the same (project, agent, key) onto
            // one deterministic owner so firing + resolved + follow-up events share state.
            let session_principal = Principal::Service {
                org: org.clone(),
                id: format!("trigger:{project}/{agent}"),
            };
            match self
                .deps
                .tasks
                .start_session_turn(
                    &session_principal,
                    SessionTurnRequest {
                        org: org.clone(),
                        project: project.clone(),
                        agent: agent.clone(),
                        operation: trigger.operation.clone(),
                        endpoint: None,
                        key,
                        on_missing: session_target.on_missing.unwrap_or_default(),
                        on_closed: session_target.on_closed.unwrap_or_default(),
                        idle_ttl: session_target.idle_ttl.map(|d| d.to_std()),
                        max_lifetime: session_target.max_lifetime.map(|d| d.to_std()),
                        input,
                        idempotency_key: format!("{}/{agent}/{operation}", event.id),
                        trigger: TriggerInfo::new(TriggerKind::Trigger, principal.sub()),
                        memory: trigger.memory.clone(),
                    },
                )
                .await
            {
                Ok(SessionTurnOutcome::Started(started)) => {
                    info!(org = %org, agent = %agent, task_id = %started.id, "agent trigger queued keyed session turn");
                    return Ok(());
                }
                Ok(SessionTurnOutcome::Dropped { reason }) => {
                    info!(org = %org, agent = %agent, %reason, "agent trigger dropped by keyed session policy");
                    return Ok(());
                }
                Err(problem) if retryable(&problem) => {
                    return Err(TriggerFailure::Retry(format!(
                        "agent {agent}: {}",
                        detail(problem)
                    )));
                }
                Err(problem) => {
                    return Err(TriggerFailure::Drop(
                        problem.detail.unwrap_or(problem.title),
                    ));
                }
            }
        }
        if let Some(swarm_target) = &trigger.swarm {
            let swarm_id = match &swarm_target.id {
                Some(source) => {
                    let raw = eval_string_expr(source, event, "trigger.swarm.id")
                        .map_err(TriggerFailure::Drop)?;
                    Some(raw.parse::<daimyo_types::ids::SwarmId>().map_err(|err| {
                        TriggerFailure::Drop(format!(
                            "trigger.swarm.id is not a valid swarm id: {err}"
                        ))
                    })?)
                }
                None => None,
            };
            let swarm_key = match &swarm_target.key {
                Some(source) => {
                    let raw = eval_string_expr(source, event, "trigger.swarm.key")
                        .map_err(TriggerFailure::Drop)?;
                    daimyo_types::session::validate_session_key(&raw)
                        .map_err(TriggerFailure::Drop)?;
                    Some(raw)
                }
                None => None,
            };
            let body = match &input {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            let swarm_principal = Principal::Service {
                org: org.clone(),
                id: format!("trigger:{project}/{agent}"),
            };
            match self
                .deps
                .tasks
                .post_swarm_trigger(
                    &swarm_principal,
                    SwarmTriggerRequest {
                        org: org.clone(),
                        project: project.clone(),
                        swarm_id,
                        swarm_key,
                        to: swarm_target.to.clone(),
                        body,
                        metadata: Some(json!({
                            "eventId": event.id,
                            "eventType": event.r#type,
                            "source": event.source,
                        })),
                        idempotency_key: format!("{}/{agent}/swarm", event.id),
                    },
                )
                .await
            {
                Ok(posted) => {
                    info!(org = %org, agent = %agent, posted, "agent trigger processed swarm target");
                    return Ok(());
                }
                Err(problem) if retryable(&problem) => {
                    return Err(TriggerFailure::Retry(format!(
                        "agent {agent}: {}",
                        detail(problem)
                    )));
                }
                Err(problem) => {
                    return Err(TriggerFailure::Drop(
                        problem.detail.unwrap_or(problem.title),
                    ));
                }
            }
        }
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
                    deadline_cap: None,
                    priority: None,
                    fairness_key: None,
                },
            )
            .await
        {
            Ok(started) => {
                info!(org = %org, agent = %agent, task_id = %started.id, "agent trigger started a task");
                Ok(())
            }
            Err(problem) if retryable(&problem) => Err(TriggerFailure::Retry(format!(
                "agent {agent}: {}",
                detail(problem)
            ))),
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
    /// External trigger subscriptions of active swarm and session machines.
    machines: Vec<daimyo_store::machine_triggers::Subscription>,
}

/// Why one trigger could not start its task.
enum TriggerFailure {
    /// Quota or database failures: retry by leaving the message unacked.
    Retry(String),
    /// Permanent failures (denied, invalid input, unknown operation): log and ack.
    Drop(String),
}

/// What became of one delivered event.
enum Handling {
    /// Every trigger it matches is settled: acknowledge it.
    Done,
    /// It waits for an active run to end (`onOverlap: queue`).
    Wait,
    /// Something it needs failed, and may work later.
    Retry(String),
}

/// What became of one claimed batch.
enum Settled {
    /// The run that was stored.
    Started(String),
    /// The trigger's own policy asks for no run.
    Skip(String),
    Postpone(String),
    Drop(String),
}

impl Settled {
    fn refused(problem: Problem) -> Self {
        if retryable(&problem) {
            Self::Postpone(detail(problem))
        } else {
            Self::Drop(detail(problem))
        }
    }
}

fn detail(problem: Problem) -> String {
    problem.detail.unwrap_or(problem.title)
}

fn batch_principal(org: &OrgName, trigger: &WorkflowTrigger) -> Principal {
    let fallback = trigger
        .resolved_source()
        .map(|s| s.identity_key())
        .unwrap_or_else(|_| "unknown".to_owned());
    Principal::Service {
        org: org.clone(),
        id: format!(
            "trigger:{}",
            trigger.nats_subject().unwrap_or(fallback.as_str())
        ),
    }
}

/// Starts the run of a claimed batch in the caller's transaction.
async fn start_batch(
    admission: &WorkflowAdmission,
    conn: &mut sqlx::PgConnection,
    org: &OrgName,
    project: &ProjectName,
    trigger: &WorkflowTrigger,
    batch: &workflow_trigger_batches::WorkflowTriggerBatchRow,
) -> Settled {
    let input = match batch_trigger_input(trigger, batch) {
        Ok(input) => input,
        Err(err) => return Settled::Drop(err),
    };
    let principal = batch_principal(org, trigger);
    let keyed = trigger.key.is_some() || trigger.cooldown.is_some() || trigger.on_overlap.is_some();
    let key_policy = keyed.then(|| TriggerKeyPolicy {
        key: batch.trigger_key.clone(),
        signal_name: trigger
            .signal_name
            .clone()
            .filter(|_| trigger.on_overlap == Some(TriggerOverlap::Signal)),
        cooldown: trigger.cooldown,
    });
    let request = StartWorkflow {
        org: org.clone(),
        project: project.clone(),
        workflow: batch.workflow.clone(),
        input,
        idempotency_key: Some(format!("batch/{}/{}", batch.id, batch.workflow)),
        trigger: TriggerInfo::new(TriggerKind::Trigger, principal.sub()),
    };
    match admission
        .start_in(conn, &principal, request, key_policy)
        .await
    {
        Ok(StartAdmissionOutcome::Started { view, .. }) => Settled::Started(view.id.to_string()),
        Ok(StartAdmissionOutcome::InCooldown { cooldown_until }) => {
            Settled::Skip(format!("in cooldown until {cooldown_until}"))
        }
        Ok(StartAdmissionOutcome::ActiveOverlap { active_run_id }) => {
            let reason = format!("run {active_run_id} is active");
            match trigger.on_overlap.unwrap_or_default() {
                TriggerOverlap::Signal | TriggerOverlap::Skip => Settled::Skip(reason),
                TriggerOverlap::Defer | TriggerOverlap::Queue => Settled::Postpone(reason),
            }
        }
        Err(problem) => Settled::refused(problem),
    }
}

/// Whether admission returned a transient failure worth a redelivery.
fn retryable(problem: &Problem) -> bool {
    matches!(
        problem.kind,
        ProblemKind::QuotaExceeded | ProblemKind::Unavailable
    )
}

/// Whether `pattern` (a NATS subject with `*`/`>` wildcards) matches `subject`.
/// Matches a NATS subject pattern (`*`, `>`) against an authenticated transport subject.
pub fn subject_matches(pattern: &str, subject: &str) -> bool {
    daimyo_machine::triggers::subject_matches(pattern, subject)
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

/// Evaluates a workflow trigger's optional `key` CEL expression into a
/// [`TriggerKeyPolicy`]. Rejects non-string or empty/whitespace-only keys.
fn trigger_key(
    trigger: &daimyo_types::crd::WorkflowTrigger,
    event: &CloudEvent,
) -> Result<Option<TriggerKeyPolicy>, String> {
    let Some(source) = &trigger.key else {
        return Ok(None);
    };
    let expr = daimyo_expr::Expr::compile(source).map_err(|err| err.to_string())?;
    let value = expr
        .eval(&event_scope(event), "trigger.key")
        .map_err(|err| err.to_string())?;
    match value {
        Value::String(key) if !key.trim().is_empty() => Ok(Some(TriggerKeyPolicy {
            key,
            signal_name: trigger
                .signal_name
                .clone()
                .filter(|_| trigger.on_overlap == Some(TriggerOverlap::Signal)),
            cooldown: trigger.cooldown,
        })),
        Value::String(_) => Err("trigger.key evaluated to an empty string".to_owned()),
        other => Err(format!(
            "trigger.key evaluated to {other}, expected a non-empty string"
        )),
    }
}

/// Evaluates a batched workflow trigger's input expression with `events` bound
/// to the array of coalesced CloudEvent objects and `event` bound to the latest
/// event. When `trigger.input` is absent, returns `{"key", "count", "events"}`.
fn batch_trigger_input(
    trigger: &daimyo_types::crd::WorkflowTrigger,
    batch: &workflow_trigger_batches::WorkflowTriggerBatchRow,
) -> Result<Value, String> {
    let Some(source) = &trigger.input else {
        return Ok(json!({
            "key": batch.trigger_key,
            "count": batch.event_count,
            "events": batch.events,
        }));
    };
    let mut scope = daimyo_expr::Scope::new();
    if let Some(latest) = batch.events.as_array().and_then(|arr| arr.last()) {
        scope = scope.with_event(latest.clone());
    }
    scope.add("events", batch.events.clone());
    let expr = daimyo_expr::Expr::compile(source).map_err(|err| err.to_string())?;
    expr.eval(&scope, "trigger.input")
        .map_err(|err| err.to_string())
}

/// Evaluates one CEL input expression against the event.
fn eval_input(source: &str, event: &CloudEvent) -> Result<Value, String> {
    let expr = daimyo_expr::Expr::compile(source).map_err(|err| err.to_string())?;
    expr.eval(&event_scope(event), "trigger.input")
        .map_err(|err| err.to_string())
}

/// Evaluates one CEL string expression against the event.
fn eval_string_expr(source: &str, event: &CloudEvent, field: &str) -> Result<String, String> {
    let expr = daimyo_expr::Expr::compile(source).map_err(|err| err.to_string())?;
    match expr
        .eval(&event_scope(event), field)
        .map_err(|err| err.to_string())?
    {
        Value::String(s) if !s.trim().is_empty() => Ok(s),
        Value::String(_) => Err(format!("{field} evaluated to an empty string")),
        other => Err(format!(
            "{field} evaluated to {other}, expected a non-empty string"
        )),
    }
}

/// The CEL scope of an event: `event` is the CloudEvent as JSON (§11.1).
fn event_scope(event: &CloudEvent) -> daimyo_expr::Scope {
    daimyo_expr::Scope::new().with_event(serde_json::to_value(event).unwrap_or(Value::Null))
}

/// Returns the swarm id if `event` signals swarm quiescence (`swarm.idle`) or
/// terminal closure (`swarm.state` with `payload.state == "closed"`), which
/// wakes workflow runs waiting on a `StepKind::Swarm` step (SPEC-0005 Stage 3).
fn swarm_wake_id(event: &CloudEvent) -> Option<&str> {
    let kind = event.data.get("kind").and_then(Value::as_str)?;
    let wakes = match kind {
        "swarm.idle" => true,
        "swarm.state" => {
            event
                .data
                .get("payload")
                .and_then(|p| p.get("state"))
                .and_then(Value::as_str)
                == Some("closed")
        }
        _ => false,
    };
    if !wakes {
        return None;
    }
    event.data.get("swarm").and_then(Value::as_str)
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

    #[test]
    fn trigger_key_evaluates_non_empty_string_and_rejects_invalid_values() {
        let event = CloudEvent::new(
            "/orgs/seven30/webhooks/grafana",
            "daimyo.seven30.ext.grafana",
            "daimyo.ext.v1",
            0,
            serde_json::json!({
                "alertname": "HighLatency",
                "empty": "   ",
                "num": 42
            }),
        );
        let mk = |key: Option<&str>| daimyo_types::crd::WorkflowTrigger {
            subject: Some("daimyo.seven30.ext.grafana".to_owned()),
            source: None,
            filter: None,
            input: None,
            key: key.map(str::to_owned),
            signal_name: None,
            on_overlap: None,
            cooldown: Some(daimyo_types::crd::Duration::from_secs(600)),
            batch_window: None,
            batch_max_events: None,
            heartbeat: None,
        };

        assert_eq!(trigger_key(&mk(None), &event).unwrap(), None);

        let policy = trigger_key(&mk(Some("event.data.alertname")), &event)
            .unwrap()
            .expect("key policy");
        assert_eq!(policy.key, "HighLatency");
        assert_eq!(policy.cooldown.unwrap().as_secs(), 600);

        assert!(trigger_key(&mk(Some("event.data.empty")), &event).is_err());
        assert!(trigger_key(&mk(Some("event.data.num")), &event).is_err());
        assert!(trigger_key(&mk(Some("event.data.missing")), &event).is_err());
    }

    #[test]
    fn batch_trigger_input_binds_events_and_latest_event_or_uses_default() {
        let batch = workflow_trigger_batches::WorkflowTriggerBatchRow {
            id: "01BATCH".to_owned(),
            org: "seven30".to_owned(),
            workflow: "inquest".to_owned(),
            project: "inquest".to_owned(),
            trigger_index: 0,
            trigger_key: "HighCPU".to_owned(),
            events: json!([
                {"id": "e1", "data": {"host": "a"}},
                {"id": "e2", "data": {"host": "b"}}
            ]),
            event_count: 2,
            flush_at: Utc::now(),
            created_at: Utc::now(),
        };
        let default_trigger = daimyo_types::crd::WorkflowTrigger {
            subject: Some("daimyo.seven30.ext.grafana".to_owned()),
            source: None,
            filter: None,
            input: None,
            key: None,
            signal_name: None,
            on_overlap: None,
            cooldown: None,
            batch_window: Some(daimyo_types::crd::Duration::from_secs(30)),
            batch_max_events: None,
            heartbeat: None,
        };
        let default_out = batch_trigger_input(&default_trigger, &batch).unwrap();
        assert_eq!(default_out["key"], "HighCPU");
        assert_eq!(default_out["count"], 2);
        assert_eq!(default_out["events"].as_array().unwrap().len(), 2);

        let custom_trigger = daimyo_types::crd::WorkflowTrigger {
            input: Some("{\"latestHost\": event.data.host, \"total\": size(events)}".to_owned()),
            ..default_trigger
        };
        let custom_out = batch_trigger_input(&custom_trigger, &batch).unwrap();
        assert_eq!(custom_out, json!({"latestHost": "b", "total": 2}));
    }
}
