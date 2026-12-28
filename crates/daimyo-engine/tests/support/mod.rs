//! Shared enabled/disabled Deskplane cleanup fixtures for engine integration tests.
//!
//! `DAIMYO_TEST_DESKPLANE_CLEANUP=1` configures every fixture broker with a
//! loopback release endpoint and runs an independent sweeper per database.
//! The adoption cleanup regression enables this fixture unconditionally.
//! No production code reads the test environment variable.

// Each integration-test binary uses a different subset of this shared fixture.
#![allow(dead_code)]
pub mod log;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::post;
use base64::Engine as _;
use daimyo_broker::Broker;
use daimyo_store::Store;
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

/// The suite's explicit opt-in for the enabled cleanup fixture.
pub const CLEANUP_ENV: &str = "DAIMYO_TEST_DESKPLANE_CLEANUP";

/// Whether the enabled cleanup fixture is requested for this test process.
pub fn cleanup_enabled() -> bool {
    matches!(std::env::var(CLEANUP_ENV).as_deref(), Ok("1"))
}

/// One authenticated release request the fake accepted.
#[derive(Clone, Debug)]
pub struct Release {
    /// The authenticated owner identity: `task:<org>/<project>/<agent>/<task>`.
    pub subject: String,
    /// The release-only token's decoded claims, unverified because the tests
    /// hold no verifier for their harness issuer.
    pub claims: Value,
    /// Whether the backend's `finish` had completed when the request arrived.
    pub backend_finished: bool,
    /// Whether the request carried no body: the owner comes only from identity.
    pub body_empty: bool,
}

/// A request the fake refused before it could record a release.
#[derive(Clone, Debug)]
pub struct Rejection {
    /// The HTTP status returned to the caller.
    pub status: u16,
    /// Why the request was refused; never contains a bearer.
    pub reason: String,
}

#[derive(Default)]
struct FakeState {
    releases: Mutex<Vec<Release>>,
    rejections: Mutex<Vec<Rejection>>,
    failed_attempts: AtomicUsize,
    backend_finished: Arc<AtomicBool>,
    /// Authenticated attempts to answer `503` before accepting one.
    fail_first: AtomicUsize,
}

/// A loopback Deskplane API that accepts only an authenticated,
/// release-purpose `POST /api/sessions/release`.
///
/// The handler records the authenticated owner subject (`sub`) and never
/// accepts an owner selector in the body. It also records whether the test
/// backend had finished before the request arrived, so a premature worker
/// release fails the test rather than silently passing.
pub struct FakeDeskplane {
    state: Arc<FakeState>,
    base: Url,
    task: JoinHandle<()>,
}

impl FakeDeskplane {
    /// Starts a fake whose first release attempt succeeds.
    pub async fn start(backend_finished: Arc<AtomicBool>) -> Self {
        Self::with_failures(backend_finished, 0).await
    }

    async fn with_failures(backend_finished: Arc<AtomicBool>, failures: usize) -> Self {
        let state = Arc::new(FakeState {
            backend_finished,
            fail_first: AtomicUsize::new(failures),
            ..FakeState::default()
        });
        let app = Router::new()
            .route("/api/sessions/release", post(release))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("the fake Deskplane binds a loopback port");
        let addr = listener
            .local_addr()
            .expect("the fake Deskplane has an address");
        let task = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                eprintln!("fake Deskplane server stopped: {error}");
            }
        });
        Self {
            state,
            base: Url::parse(&format!("http://{addr}/")).expect("the fake Deskplane URL"),
            task,
        }
    }

    pub fn fail_next(&self, attempts: usize) {
        self.state.fail_first.store(attempts, Ordering::SeqCst);
    }

    /// The canonical release endpoint the broker must be configured with.
    pub fn release_url(&self) -> Url {
        self.base
            .join("api/sessions/release")
            .expect("the release path joins the fake base")
    }

    /// Every accepted release request, oldest first.
    pub fn releases(&self) -> Vec<Release> {
        self.state.releases.lock().expect("lock").clone()
    }

    /// How many release requests the fake accepted.
    pub fn release_count(&self) -> usize {
        self.state.releases.lock().expect("lock").len()
    }

    /// Requests refused before a release was recorded.
    pub fn rejections(&self) -> Vec<Rejection> {
        self.state.rejections.lock().expect("lock").clone()
    }

    /// Authenticated attempts answered with `503`.
    pub fn failed_attempts(&self) -> usize {
        self.state.failed_attempts.load(Ordering::SeqCst)
    }

    /// Waits for one accepted release, failing early on a malformed request.
    ///
    /// The 30 s sweep cadence plus one retry backoff fits the documented
    /// 120 s terminal-to-release bound; callers pass that bound here.
    pub async fn wait_for_release(&self, timeout: Duration) -> Release {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rejections = self.rejections();
            if let Some(rejection) = rejections.first() {
                panic!(
                    "the fake Deskplane refused a release request ({}): {}; \
                     accepted={}, failed_attempts={}",
                    rejection.status,
                    rejection.reason,
                    self.release_count(),
                    self.failed_attempts()
                );
            }
            if let Some(release) = self.releases().into_iter().next() {
                return release;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no Deskplane release within {timeout:?}; failed_attempts={}, accepted={}, \
                 rejections={rejections:?}",
                self.failed_attempts(),
                self.release_count()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for FakeDeskplane {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn release(
    State(state): State<Arc<FakeState>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return reject(&state, StatusCode::UNAUTHORIZED, "missing Authorization");
    };
    let Ok(auth) = value.to_str() else {
        return reject(
            &state,
            StatusCode::UNAUTHORIZED,
            "Authorization is not valid ASCII",
        );
    };
    let Some(token) = auth.strip_prefix("Bearer ") else {
        return reject(
            &state,
            StatusCode::UNAUTHORIZED,
            "Authorization is not a bearer token",
        );
    };
    let Some(claims) = decode_claims(token) else {
        return reject(&state, StatusCode::UNAUTHORIZED, "token payload is invalid");
    };
    if claims.get("purpose").and_then(Value::as_str) != Some("deskplane-release") {
        return reject(
            &state,
            StatusCode::UNAUTHORIZED,
            "token is not release-purpose",
        );
    }
    if claims.get("aud").and_then(Value::as_str) != Some("deskplane") {
        return reject(
            &state,
            StatusCode::UNAUTHORIZED,
            "token audience is not deskplane",
        );
    }
    let Some(subject) = claims.get("sub").and_then(Value::as_str).map(str::to_owned) else {
        return reject(
            &state,
            StatusCode::UNAUTHORIZED,
            "token has no owner subject",
        );
    };
    if !body.is_empty() {
        return reject(
            &state,
            StatusCode::BAD_REQUEST,
            "release request carried an owner selector body",
        );
    }
    if !state.backend_finished.load(Ordering::SeqCst) {
        return reject(
            &state,
            StatusCode::CONFLICT,
            "release attempted before backend finish",
        );
    }
    // One injectable recoverable failure: a 5xx makes the broker defer and
    // retry from the durable row, which the next sweep owns.
    let fail = state
        .fail_first
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok();
    if fail {
        state.failed_attempts.fetch_add(1, Ordering::SeqCst);
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    state.releases.lock().expect("lock").push(Release {
        subject,
        claims,
        backend_finished: state.backend_finished.load(Ordering::SeqCst),
        body_empty: true,
    });
    StatusCode::OK
}

fn reject(state: &FakeState, status: StatusCode, reason: &str) -> StatusCode {
    state.rejections.lock().expect("lock").push(Rejection {
        status: status.as_u16(),
        reason: reason.to_owned(),
    });
    status
}

fn decode_claims(token: &str) -> Option<Value> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// A cleanup sweeper running beside the fixture engines.
///
/// The production server runs exactly one of these under
/// `LockKey::DeskplaneCleanup`; tests own its cancellation and join so a
/// stopped engine never leaves a worker behind.
pub struct CleanupSweeper {
    shutdown: CancellationToken,
    task: Option<JoinHandle<daimyo_broker::Result<()>>>,
}

impl CleanupSweeper {
    /// Spawns `Broker::cleanup_sweeper` with the fixture's broker and store.
    pub fn start(broker: Arc<Broker>, store: Store) -> Self {
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let task = tokio::spawn(async move { broker.cleanup_sweeper(store, token).await });
        Self {
            shutdown,
            task: Some(task),
        }
    }

    /// Requests shutdown without waiting; [`CleanupSweeper::stop`] joins.
    pub fn cancel(&self) {
        self.shutdown.cancel();
    }

    /// Cancels and joins the sweeper, asserting it exited cleanly.
    pub async fn stop(mut self) {
        self.cancel();
        match self.task.take().expect("sweeper task").await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => panic!("the cleanup sweeper failed: {error}"),
            Err(error) => panic!("the cleanup sweeper task ended unexpectedly: {error}"),
        }
    }
}

impl Drop for CleanupSweeper {
    fn drop(&mut self) {
        self.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

/// One fake endpoint and independent worker retained for a test database.
pub struct CleanupFixture {
    fake: Option<FakeDeskplane>,
    sweeper: Mutex<Option<CleanupSweeper>>,
}

impl CleanupFixture {
    pub async fn new(enabled: bool, backend_finished: Arc<AtomicBool>) -> Self {
        Self {
            fake: if enabled {
                Some(FakeDeskplane::start(backend_finished).await)
            } else {
                None
            },
            sweeper: Mutex::new(None),
        }
    }

    pub fn release_url(&self) -> Option<Url> {
        self.fake.as_ref().map(FakeDeskplane::release_url)
    }

    pub fn configure(
        &self,
        mut config: daimyo_broker::BrokerConfig,
    ) -> daimyo_broker::BrokerConfig {
        config.deskplane_release_url = self.release_url();
        config
    }

    pub fn start_worker(&self, broker: Arc<Broker>, store: Store) {
        if self.fake.is_some() {
            self.sweeper
                .lock()
                .expect("lock")
                .get_or_insert_with(|| CleanupSweeper::start(broker, store));
        }
    }

    pub fn fake(&self) -> &FakeDeskplane {
        self.fake.as_ref().expect("cleanup fixture enabled")
    }

    pub async fn stop(&self) {
        let sweeper = self.sweeper.lock().expect("lock").take();
        if let Some(sweeper) = sweeper {
            sweeper.stop().await;
        }
    }
}

impl Drop for CleanupFixture {
    fn drop(&mut self) {
        self.sweeper.get_mut().expect("lock").take();
    }
}
