//! Which turn's trace a session pod's calls belong to (§15.4).
//!
//! A session's pod outlives its turns, and each turn is a task with its own
//! trace, whose root span both sides derive from the turn's id
//! ([`daimyo_telemetry::task_root`]). The sidecar cannot see turn boundaries,
//! so it asks the Daimyo API for the session's running turn, as `ask_user`
//! does ([`crate::ask`]), and keeps the answer for [`FRESH`]: a call that
//! arrives with no `traceparent` of its own joins that turn's trace, and one
//! between turns, or when the API does not answer in time, the session's.

use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_types::contract::ports;
use serde_json::Value;

/// How long a looked-up turn is taken as still running. A call in the first
/// moment of a new turn may still join the one before.
const FRESH: Duration = Duration::from_secs(1);

/// How long a call waits on the lookup before going on without it.
const LOOKUP_TIMEOUT: Duration = Duration::from_millis(300);

/// The pod's one session's turns.
pub fn turns() -> &'static Turns {
    static TURNS: std::sync::LazyLock<Turns> = std::sync::LazyLock::new(Turns::default);
    &TURNS
}

/// The session's running turn, as last looked up.
#[derive(Default)]
pub struct Turns {
    last: tokio::sync::Mutex<Option<(Instant, Option<Arc<str>>)>>,
}

impl Turns {
    /// The `traceparent` of the running turn's root span, or `None` between
    /// turns or when the API did not say. At most one lookup is in flight;
    /// callers meanwhile wait for its answer.
    pub async fn root(&self) -> Option<String> {
        self.root_with(lookup).await
    }

    async fn root_with<F, Fut>(&self, lookup: F) -> Option<String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Option<String>>,
    {
        let mut last = self.last.lock().await;
        let turn = match &*last {
            Some((at, turn)) if at.elapsed() < FRESH => turn.clone(),
            _ => {
                let turn = tokio::time::timeout(LOOKUP_TIMEOUT, lookup())
                    .await
                    .ok()
                    .flatten()
                    .map(Arc::from);
                *last = Some((Instant::now(), turn.clone()));
                turn
            }
        };
        drop(last);
        turn.map(|turn| daimyo_telemetry::format_traceparent(&daimyo_telemetry::task_root(&turn)))
    }
}

/// The session's running turn, from the Daimyo API's loopback proxy.
async fn lookup() -> Option<String> {
    static CLIENT: std::sync::LazyLock<reqwest::Client> = std::sync::LazyLock::new(|| {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(LOOKUP_TIMEOUT)
            .build()
            .expect("the turn-lookup client builds")
    });
    let response = CLIENT
        .get(format!(
            "http://127.0.0.1:{}/v1/workload/parent",
            ports::API
        ))
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let body: Value = response.json().await.ok()?;
    body.get("task").and_then(Value::as_str).map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn a_running_turn_names_its_own_trace_and_is_looked_up_once_while_fresh() {
        let turns = Turns::default();
        let asked = AtomicUsize::new(0);
        let ask = || async {
            asked.fetch_add(1, Ordering::SeqCst);
            Some("01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned())
        };
        let first = turns.root_with(ask).await.unwrap();
        let again = turns.root_with(ask).await.unwrap();
        assert_eq!(first, again);
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        assert_eq!(
            first,
            daimyo_telemetry::format_traceparent(&daimyo_telemetry::task_root(
                "01J9Z8GYB2M3N4P5Q6R7S8T9V0"
            )),
            "the engine derives the same root from the turn's id"
        );
    }

    #[tokio::test]
    async fn between_turns_or_without_an_answer_there_is_no_turn() {
        let turns = Turns::default();
        assert_eq!(turns.root_with(|| async { None }).await, None);
        let slow = Turns::default();
        let never = || async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Some("late".to_owned())
        };
        assert_eq!(
            slow.root_with(never).await,
            None,
            "a slow API is not waited on"
        );
    }
}
