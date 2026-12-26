//! Logs every tool call of every agent when it starts, and again while it
//! stays open.
//!
//! The host opens a `gen_ai.tool` span for each call, of root, child and job
//! agents alike, and drops it with the result. [`layer`] follows those spans.
//! The runner tells it what the spans cannot with events under [`TARGET`]:
//! the tool a wrapper call reaches, and the turns and runs that ended.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber as _;
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::{LookupSpan, SpanRef};

/// How long a call stays open before its first report, and between reports.
pub const REPORT_EVERY: Duration = Duration::from_secs(60);

/// The target of the events [`layer`] reads.
const TARGET: &str = "daimyo_molecule::tool_calls";

/// The wrapper call `call_id` reaches `tool`. Emit it where the wrapper's
/// arguments are first seen, inside the calling agent's span.
pub(crate) fn wrapped(call_id: &str, tool: &str) {
    tracing::info!(
        target: TARGET,
        { gen_ai.tool.call.id = call_id, wrapped_tool = tool },
        "wrapped tool call"
    );
}

/// The turn `a2a_task_id` was canceled: the calls of its own agents end with
/// it. Its jobs go on.
pub(crate) fn turn_canceled(a2a_task_id: &str) {
    tracing::info!(target: TARGET, canceled_turn = a2a_task_id, "turn canceled");
}

/// The run `workload` is being removed, with every call still open in it.
pub(crate) fn run_removed(workload: &str) {
    tracing::info!(target: TARGET, removed_run = workload, "run removed");
}

/// The layer that reports open tool calls every `every`.
pub fn layer<S>(every: Duration) -> impl Layer<S> + Send + Sync
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    ToolCalls {
        every,
        open: Mutex::default(),
    }
}

struct ToolCalls {
    every: Duration,
    /// The open calls, by their span.
    open: Mutex<HashMap<Id, Open>>,
}

/// What a `molecule_turn` span says of its turn.
#[derive(Clone, Default)]
struct Turn {
    workload: String,
    task_id: String,
    a2a_task_id: String,
}

/// What a `gen_ai.agent` span says of its agent.
struct Agent {
    background: bool,
    /// Wrapper calls whose tool was named before their span opened.
    wrapped: HashMap<String, String>,
}

/// One open call.
struct Open {
    turn: Turn,
    /// Whether a background job made the call.
    background: bool,
    /// The calling agent's span.
    agent: Option<Id>,
    call_id: String,
    /// The tool a wrapper reaches, once known. Dropping the sender ends the
    /// reports.
    tool: watch::Sender<Option<String>>,
}

/// The fields of a span or event, as text.
#[derive(Default)]
struct Fields(HashMap<&'static str, String>);

impl Fields {
    fn take(&mut self, name: &str) -> String {
        self.0.remove(name).unwrap_or_default()
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }
}

/// The id of the nearest agent span at or above `span`, and whether any agent
/// from there up is a job.
fn agent_of<S>(span: Option<SpanRef<'_, S>>) -> (Option<Id>, bool)
where
    S: for<'a> LookupSpan<'a>,
{
    let mut nearest = None;
    let mut background = false;
    for span in span.into_iter().flat_map(|span| span.scope()) {
        if let Some(agent) = span.extensions().get::<Agent>() {
            nearest.get_or_insert_with(|| span.id());
            background |= agent.background;
        }
    }
    (nearest, background)
}

impl<S> Layer<S> for ToolCalls
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let name = attrs.metadata().name();
        if !matches!(name, "molecule_turn" | "gen_ai.agent" | "gen_ai.tool") {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        match name {
            "molecule_turn" => span.extensions_mut().insert(Turn {
                workload: fields.take("workload"),
                task_id: fields.take("task_id"),
                a2a_task_id: fields.take("a2a_task_id"),
            }),
            "gen_ai.agent" => span.extensions_mut().insert(Agent {
                background: fields.take("background") == "true",
                wrapped: HashMap::new(),
            }),
            _ => {
                // Without a runtime there is nothing to report from.
                let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                    return;
                };
                let turn = span
                    .scope()
                    .find_map(|span| span.extensions().get::<Turn>().cloned())
                    .unwrap_or_default();
                let (agent, background) = agent_of(span.parent());
                let call_id = fields.take("gen_ai.tool.call.id");
                let named = agent.as_ref().and_then(|agent| {
                    ctx.span(agent)?
                        .extensions_mut()
                        .get_mut::<Agent>()?
                        .wrapped
                        .remove(&call_id)
                });
                let (tool, updates) = watch::channel(named);
                let report = Report {
                    every: self.every,
                    turn: turn.clone(),
                    call_id: call_id.clone(),
                    path: fields.take("molecule.agent.path"),
                    name: fields.take("gen_ai.tool.name"),
                };
                runtime.spawn(report.run(updates).with_current_subscriber());
                self.open().insert(
                    id.clone(),
                    Open {
                        turn,
                        background,
                        agent,
                        call_id,
                        tool,
                    },
                );
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        if event.metadata().target() != TARGET {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        if let Some(turn) = fields.0.get("canceled_turn") {
            self.open()
                .retain(|_, open| open.background || &open.turn.a2a_task_id != turn);
        } else if let Some(workload) = fields.0.get("removed_run") {
            self.open()
                .retain(|_, open| &open.turn.workload != workload);
        } else if let Some(tool) = fields.0.remove("wrapped_tool") {
            let call_id = fields.take("gen_ai.tool.call.id");
            let (agent, _) = agent_of(ctx.event_span(event));
            let open = self.open();
            match open
                .values()
                .find(|open| open.agent == agent && open.call_id == call_id)
            {
                Some(open) => {
                    open.tool.send_replace(Some(tool));
                }
                None => {
                    drop(open);
                    if let Some(span) = agent.and_then(|agent| ctx.span(&agent))
                        && let Some(agent) = span.extensions_mut().get_mut::<Agent>()
                    {
                        agent.wrapped.insert(call_id, tool);
                    }
                }
            }
        }
    }

    fn on_close(&self, id: Id, _: Context<'_, S>) {
        self.open().remove(&id);
    }
}

impl ToolCalls {
    fn open(&self) -> std::sync::MutexGuard<'_, HashMap<Id, Open>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The lines of one call.
struct Report {
    every: Duration,
    turn: Turn,
    call_id: String,
    path: String,
    name: String,
}

impl Report {
    /// Logs the start, then the call every `every` until its sender is gone.
    async fn run(self, mut tool: watch::Receiver<Option<String>>) {
        let started = Instant::now();
        // A wrapper's line waits for the tool it reaches, which the policy
        // check names right after the call opens.
        if self.name == crate::bindings::MCP_CALL && tool.borrow().is_none() {
            let _ = tokio::time::timeout(self.every, tool.changed()).await;
        }
        let name = tool.borrow().clone().unwrap_or_else(|| self.name.clone());
        let Turn {
            task_id,
            a2a_task_id,
            ..
        } = &self.turn;
        tracing::info!(%task_id, %a2a_task_id, gen_ai.tool.name = %name,
            gen_ai.tool.call.id = %self.call_id, molecule.agent.path = %self.path,
            "tool call started");
        let mut next = started + self.every;
        loop {
            tokio::select! {
                biased;
                changed = tool.changed() => if changed.is_err() {
                    return;
                },
                () = tokio::time::sleep_until(next) => {
                    let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    tracing::info!(%task_id, %a2a_task_id, gen_ai.tool.name = %name,
                        gen_ai.tool.call.id = %self.call_id, molecule.agent.path = %self.path,
                        molecule.tool.elapsed_ms = elapsed, "tool call still running");
                    next += self.every;
                }
            }
        }
    }
}
