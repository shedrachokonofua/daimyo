//! What a listener's requests may still do once the server shuts down.
//!
//! Graceful shutdown waits for every response, and an event stream never ends
//! on its own. A response of unknown length therefore fails as soon as
//! shutdown starts: the client sees a lost connection, never the end of the
//! stream, and resumes as it does after any other lost connection. Every
//! other request gets [`REQUEST_DRAIN`] to finish.

use std::time::Duration;

use axum::Router;
use axum::body::{Body, HttpBody};
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

/// How long requests in flight get to finish once shutdown starts.
pub const REQUEST_DRAIN: Duration = Duration::from_secs(5);

/// One shutdown deadline, shared by every listener of a server.
#[derive(Clone)]
pub struct Drain {
    shutdown: CancellationToken,
    /// Cancelled [`REQUEST_DRAIN`] after `shutdown`.
    cut: CancellationToken,
}

impl Drain {
    /// Starts the deadline's clock when `shutdown` is cancelled.
    pub fn new(shutdown: CancellationToken) -> Self {
        let cut = CancellationToken::new();
        tokio::spawn({
            let (shutdown, cut) = (shutdown.clone(), cut.clone());
            async move {
                shutdown.cancelled().await;
                tokio::time::sleep(REQUEST_DRAIN).await;
                cut.cancel();
            }
        });
        Self { shutdown, cut }
    }

    /// Bounds every request and response of `router`.
    pub fn bound(&self, router: Router) -> Router {
        router.layer(axum::middleware::from_fn_with_state(self.clone(), bound))
    }
}

async fn bound(State(drain): State<Drain>, request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    // Dropping the handler gives back what it holds, such as a database
    // transaction.
    let response = tokio::select! {
        biased;
        response = next.run(request) => response,
        () = drain.cut.cancelled() => {
            tracing::warn!(%method, %path, "shutdown deadline passed; cut a request in flight");
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail("the server is shutting down"),
            );
        }
    };
    if response.body().size_hint().exact().is_some() {
        return response;
    }
    let (parts, body) = response.into_parts();
    let shutdown = drain.shutdown;
    let body = Body::from_stream(async_stream::stream! {
        let mut chunks = body.into_data_stream();
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => {
                    yield Err(std::io::Error::other("the server is shutting down"));
                    break;
                }
                chunk = chunks.next() => match chunk {
                    Some(chunk) => yield chunk.map_err(std::io::Error::other),
                    None => break,
                },
            }
        }
    });
    Response::from_parts(parts, body)
}
