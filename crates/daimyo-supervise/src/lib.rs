//! Fault isolation for the server's long-running loops.
//!
//! A panic in one config watch, engine loop or publisher must not stop its
//! siblings or exit the process. [`supervise`] runs a loop, catches a panic
//! out of it, logs it with the loop's name, waits out an exponential backoff
//! and starts the loop again from scratch; a loop that returns is not
//! restarted. [`supervise_fallible`] also restarts a loop that returns an
//! error, for roles whose errors are transient (a database or NATS restart).

use std::any::Any;
use std::fmt::Display;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::FutureExt;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// The wait before the first restart; it doubles after each failure.
pub const INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/// The longest wait between restarts. A run that lasted at least this long
/// before failing resets the backoff to [`INITIAL_BACKOFF`].
pub const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// Runs the future `start` builds until it returns, rebuilding and rerunning
/// it after every panic.
///
/// `name` identifies the loop in the panic log. Returns the loop's output, or
/// `None` when `shutdown` is cancelled while waiting to restart.
///
/// The panicked future is dropped before the restart; `start` must build the
/// loop from state that stays valid across a panic (cloned handles, the
/// store), which every server loop already does.
pub async fn supervise<T, F, Fut>(name: &str, shutdown: &CancellationToken, start: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    run(name, shutdown, backoff, start, |_| None).await
}

/// Like [`supervise`], and a loop that returns `Err` is restarted after the
/// same backoff too; only `Ok` ends supervision.
pub async fn supervise_fallible<T, E, F, Fut>(
    name: &str,
    shutdown: &CancellationToken,
    start: F,
) -> Option<T>
where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    run(name, shutdown, backoff, start, error_text)
        .await
        .and_then(Result::ok)
}

/// The failure [`supervise_fallible`] restarts on: an `Err`.
fn error_text<T, E: Display>(output: &Result<T, E>) -> Option<String> {
    output.as_ref().err().map(ToString::to_string)
}

#[derive(Clone, Copy)]
struct Backoff {
    initial: Duration,
    max: Duration,
}

impl Backoff {
    const fn new(initial: Duration, max: Duration) -> Self {
        Self { initial, max }
    }
}

/// Runs `start`'s loop until it returns an output `failure` accepts (`None`),
/// restarting it after a panic or a rejected output.
async fn run<T, F, Fut>(
    name: &str,
    shutdown: &CancellationToken,
    limits: Backoff,
    mut start: F,
    failure: impl Fn(&T) -> Option<String>,
) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let mut backoff = limits.initial;
    loop {
        let started = Instant::now();
        // Nothing of a panicked future is observed after the unwind: it is
        // dropped here and `start` builds a fresh one.
        let (what, detail) = match AssertUnwindSafe(start()).catch_unwind().await {
            Ok(output) => match failure(&output) {
                None => return Some(output),
                Some(error) => ("failed", error),
            },
            Err(payload) => ("panicked", panic_message(payload.as_ref()).to_owned()),
        };
        if started.elapsed() >= limits.max {
            backoff = limits.initial;
        }
        tracing::error!(
            task = name,
            error = %detail,
            restart_in = ?backoff,
            "supervised task {what}; restarting it"
        );
        tokio::select! {
            () = shutdown.cancelled() => return None,
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(limits.max);
    }
}

/// The text of a caught panic payload (`panic!` with a literal or a format
/// string); other payload types have no text.
pub fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&'static str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    const SHORT: Backoff = Backoff::new(Duration::from_millis(5), Duration::from_millis(5));

    #[tokio::test]
    async fn a_loop_that_panics_once_is_restarted() {
        let runs = Arc::new(AtomicUsize::new(0));
        let shutdown = CancellationToken::new();
        let start = || {
            let runs = runs.clone();
            async move {
                if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                    panic!("first run fails");
                }
                "second run returns"
            }
        };
        let output = run("flaky", &shutdown, SHORT, start, |_| None).await;
        assert_eq!(output, Some("second run returns"));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_loop_that_errs_once_is_restarted_when_fallible() {
        let runs = Arc::new(AtomicUsize::new(0));
        let shutdown = CancellationToken::new();
        let start = || {
            let runs = runs.clone();
            async move {
                match runs.fetch_add(1, Ordering::SeqCst) {
                    0 => Err("connection refused"),
                    n => Ok(n),
                }
            }
        };
        let output = run("transient", &shutdown, SHORT, start, error_text).await;
        assert_eq!(output, Some(Ok(1)));
    }

    #[tokio::test]
    async fn shutdown_stops_the_restarts() {
        let runs = Arc::new(AtomicUsize::new(0));
        let shutdown = CancellationToken::new();
        let start = || {
            let runs = runs.clone();
            let shutdown = shutdown.clone();
            async move {
                if runs.fetch_add(1, Ordering::SeqCst) == 2 {
                    shutdown.cancel();
                }
                panic!("always fails")
            }
        };
        let output: Option<()> = run("always", &shutdown, SHORT, start, |_| None).await;
        assert_eq!(output, None);
        assert_eq!(runs.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn panic_payloads_name_their_message() {
        let payload = std::panic::catch_unwind(|| panic!("boom {}", 1)).unwrap_err();
        assert_eq!(panic_message(payload.as_ref()), "boom 1");
        let payload = std::panic::catch_unwind(|| panic!("static")).unwrap_err();
        assert_eq!(panic_message(payload.as_ref()), "static");
    }
}
