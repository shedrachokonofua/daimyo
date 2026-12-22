//! The sidecar's client of the Daimyo API for tool approvals (§9.4).
//!
//! An `ask` decision parks the call on an approval through the workload's own
//! Daimyo API grant (`POST /v1/tasks/{id}/tool-approvals` for a task,
//! `POST /v1/sessions/{id}/tool-approvals` for a session), polls it until it
//! resolves or expires. Rule, person, session-scope and expiry decisions are
//! audited through the matching `tool-calls` route. The credential
//! never leaves the sidecar: the client sends the API grant's task token
//! itself, and the routes accept only the workload's own token.
//!
//! A grants file without an API grant (the conformance kit's in-memory
//! grants) has no client, and the policy engine fails every `ask` closed.

use std::time::Duration;

use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::tool_policy::{TOOL_APPROVAL_BODY_LIMIT, ToolDecision};
use serde_json::{Value, json};
use url::Url;

/// The most time one approval poll waits between reads (§9.4).
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// The HTTP timeout of one approval API call.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// The first wait before a transient poll failure is read again; it doubles
/// per failure up to [`POLL_RETRY_MAX`] (§9.4).
const POLL_RETRY_BASE: Duration = Duration::from_millis(200);

/// The longest wait between reads of a failing approval API.
const POLL_RETRY_MAX: Duration = Duration::from_secs(2);

/// The sidecar's view of one parked approval (§9.4).
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalPoll {
    /// Approval id.
    pub id: String,
    /// Current state (`open`, `resolved`, `expired`, `canceled`).
    pub state: String,
    /// The decision, once resolved (`allow_once`, `allow_session`, `deny`).
    #[serde(default)]
    pub decision: Option<String>,
    /// The note a `deny` carries, returned to the agent.
    #[serde(default)]
    pub note: Option<String>,
}

impl ApprovalPoll {
    /// Whether the approval is still waiting on a person.
    pub fn is_open(&self) -> bool {
        self.state == "open"
    }

    /// Whether the approval allows the parked call to proceed.
    pub fn allows(&self) -> bool {
        self.state == "resolved"
            && matches!(
                self.decision.as_deref(),
                Some("allow_once" | "allow_session")
            )
    }
}

/// The client the policy engine parks, polls and audits tool calls through.
pub struct ApprovalApi {
    /// The task's Daimyo API grant, reached directly: the sidecar is the
    /// only holder of the task token.
    upstream: Url,
    /// The task token the API grant carries.
    token: String,
    /// The workload identity in the grants file: its kind picks the API
    /// route, its id names the task or session.
    workload: daimyo_types::workload::Workload,
    client: reqwest::Client,
}

impl ApprovalApi {
    /// Builds the client from the grants file's Daimyo API grant, or `None`
    /// when the file has none.
    pub fn from_grants(grants: &GrantsFile) -> Option<Self> {
        let (upstream, token) = grants.grants.iter().find_map(|grant| match grant {
            IssuedGrant::DaimyoApi {
                upstream, token, ..
            } => Some((upstream.clone(), token.expose().to_owned())),
            _ => None,
        })?;
        Some(Self {
            upstream,
            token,
            workload: grants.workload.clone(),
            client: reqwest::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
                .expect("reqwest client builds"),
        })
    }

    /// The API root the workload's routes live under: `/v1/tasks/{id}/` for
    /// a task, `/v1/sessions/{id}/` for a session.
    fn root(&self) -> String {
        match self.workload {
            daimyo_types::workload::Workload::Task(_) => format!("/v1/tasks/{}/", self.workload),
            daimyo_types::workload::Workload::Session(_) => {
                format!("/v1/sessions/{}/", self.workload)
            }
        }
    }

    /// Parks `call` on an approval (§9.4), returning the parked approval's
    /// id, or `None` when a prior `allow_session` resolution already covers
    /// the call.
    pub async fn park(
        &self,
        server: Option<&str>,
        tool: &str,
        args: &Value,
        policy: &str,
        timeout_secs: u32,
        background: Option<&(String, String)>,
    ) -> Result<Option<String>, ApprovalError> {
        let mut body = json!({
            "server": server,
            "tool": tool,
            "args": args,
            "policy": policy,
            "timeoutSecs": timeout_secs,
        });
        if let Some((generation, native_id)) = background {
            body["backgroundJob"] = json!({ "id": native_id, "generation": generation });
        }
        // An oversize park is refused here, before megabytes of arguments
        // are uploaded only for the API to answer 413.
        let size = serde_json::to_vec(&body)
            .map_err(|_| ApprovalError::Shape)?
            .len();
        if size > TOOL_APPROVAL_BODY_LIMIT {
            return Err(ApprovalError::TooLarge { size: Some(size) });
        }
        let response = self
            .post(&format!("{}tool-approvals", self.root()), &body)
            .await?;
        let parsed: Value = response.json().await.map_err(ApprovalError::Transport)?;
        if parsed.get("allowed").and_then(Value::as_bool) == Some(true) {
            return Ok(None);
        }
        let id = parsed
            .get("approvalId")
            .and_then(Value::as_str)
            .ok_or(ApprovalError::Shape)?
            .to_owned();
        Ok(Some(id))
    }

    /// Polls `approval` until it leaves the `open` state or `deadline`
    /// passes (§9.4). A poll past the deadline reads back whatever the
    /// server holds: the server expires the approval on that poll, so the
    /// caller sees `expired`.
    ///
    /// A transient failure (see [`ApprovalError::is_transient`]) never
    /// decides the call: the poll waits with backoff and reads again, until
    /// the deadline. A definitive failure, or a transient one still failing
    /// at the deadline, is returned and the call is refused.
    pub async fn poll(
        &self,
        approval: &str,
        deadline: std::time::Instant,
    ) -> Result<ApprovalPoll, ApprovalError> {
        let path = format!("{}tool-approvals/{approval}", self.root());
        let mut retry = POLL_RETRY_BASE;
        loop {
            let read = match self.get(&path).await {
                Ok(response) => response
                    .json::<ApprovalPoll>()
                    .await
                    .map_err(ApprovalError::Transport),
                Err(err) => Err(err),
            };
            match read {
                Ok(poll) => {
                    if !poll.is_open() || std::time::Instant::now() >= deadline {
                        return Ok(poll);
                    }
                    retry = POLL_RETRY_BASE;
                    tokio::time::sleep(POLL_INTERVAL).await;
                }
                Err(err) if err.is_transient() && std::time::Instant::now() < deadline => {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    tokio::time::sleep(retry.min(remaining)).await;
                    retry = (retry * 2).min(POLL_RETRY_MAX);
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Audits one decision (§9.4), naming its policy or approval source.
    pub async fn audit(
        &self,
        server: Option<&str>,
        tool: &str,
        policy: &str,
        decision: ToolDecision,
        background: Option<&(String, String)>,
    ) -> Result<(), ApprovalError> {
        let mut body = json!({
            "server": server,
            "tool": tool,
            "policy": policy,
            "decision": decision.as_str(),
        });
        if let Some((generation, native_id)) = background {
            body["backgroundJob"] = json!({ "id": native_id, "generation": generation });
        }
        self.post(&format!("{}tool-calls", self.root()), &body)
            .await?;
        Ok(())
    }

    /// `GET` one path of the API grant.
    async fn get(&self, path: &str) -> Result<reqwest::Response, ApprovalError> {
        let response = self
            .client
            .get(self.url(path)?)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(ApprovalError::Transport)?;
        self.checked(response).await
    }

    /// `POST` one path of the API grant.
    async fn post(&self, path: &str, body: &Value) -> Result<reqwest::Response, ApprovalError> {
        let response = self
            .client
            .post(self.url(path)?)
            .bearer_auth(&self.token)
            .json(body)
            .send()
            .await
            .map_err(ApprovalError::Transport)?;
        self.checked(response).await
    }

    /// The absolute URL of `path` on the API grant's upstream.
    fn url(&self, path: &str) -> Result<Url, ApprovalError> {
        self.upstream.join(path).map_err(|_| ApprovalError::Shape)
    }

    /// The response, or an error naming its status: the body never reaches a
    /// log, since it may echo the call's arguments.
    async fn checked(
        &self,
        response: reqwest::Response,
    ) -> Result<reqwest::Response, ApprovalError> {
        if response.status().is_success() {
            Ok(response)
        } else if response.status() == reqwest::StatusCode::CONFLICT {
            Err(ApprovalError::NoRunningTurn)
        } else if response.status() == reqwest::StatusCode::PAYLOAD_TOO_LARGE {
            Err(ApprovalError::TooLarge { size: None })
        } else {
            Err(ApprovalError::Status(response.status().as_u16()))
        }
    }
}

/// Why an approval API call failed.
#[derive(Debug, thiserror::Error)]
pub enum ApprovalError {
    /// The API was unreachable.
    #[error("the approval API is unreachable: {0}")]
    Transport(reqwest::Error),
    /// The API refused the call.
    #[error("the approval API answered {0}")]
    Status(u16),
    /// The task or session has no running turn to receive the call.
    #[error("the approval API answered 409: session/task has no running turn")]
    NoRunningTurn,
    /// The request is over [`TOOL_APPROVAL_BODY_LIMIT`]: refused before it
    /// was sent (`size` is the request's JSON size), or answered 413 by the
    /// API or something in front of it.
    #[error("{}", too_large(*.size))]
    TooLarge {
        /// Bytes of JSON the request came to, when the sidecar measured it.
        size: Option<usize>,
    },
    /// The API's answer was not the shape the sidecar reads.
    #[error("the approval API's answer was not the expected shape")]
    Shape,
}

/// The agent-facing text of [`ApprovalError::TooLarge`]. It names sizes
/// only, never the arguments.
fn too_large(size: Option<usize>) -> String {
    let request = match size {
        Some(size) => format!("the call's arguments make a {size}-byte request"),
        None => "the call's arguments are too large".to_owned(),
    };
    format!(
        "the approval request was rejected: 413 payload too large ({request}; an approval \
         carries at most {TOOL_APPROVAL_BODY_LIMIT} bytes). Pass large content as a file, \
         not inline in the arguments"
    )
}

impl ApprovalError {
    /// Whether a later read may succeed: the API was unreachable, the
    /// connection failed mid-body, or the API answered 5xx. A 4xx, or an
    /// answer of the wrong shape or body, is definitive and fails the call
    /// closed at once (§9.4).
    pub fn is_transient(&self) -> bool {
        match self {
            ApprovalError::Transport(err) => !err.is_decode(),
            ApprovalError::Status(code) => *code >= 500,
            ApprovalError::NoRunningTurn
            | ApprovalError::TooLarge { .. }
            | ApprovalError::Shape => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use axum::extract::{OriginalUri, State};
    use axum::http::{HeaderMap, Method, StatusCode};
    use axum::routing::{get, post};
    use daimyo_types::grants::SecretString;
    use tokio::sync::Mutex;

    const SESSION: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TOKEN: &str = "session-token";

    #[derive(Debug, PartialEq)]
    struct RecordedRequest {
        method: Method,
        path: String,
        authorization: String,
        body: Value,
    }

    type Requests = Arc<Mutex<Vec<RecordedRequest>>>;

    async fn record(
        State(requests): State<Requests>,
        method: Method,
        OriginalUri(uri): OriginalUri,
        headers: HeaderMap,
        body: axum::body::Bytes,
    ) -> axum::Json<Value> {
        let response = if method == Method::GET {
            json!({"id": "approval", "state": "resolved", "decision": "allow_once"})
        } else if uri.path().ends_with("/tool-approvals") {
            json!({"approvalId": "approval", "allowed": false})
        } else {
            json!({})
        };
        requests.lock().await.push(RecordedRequest {
            method,
            path: uri.path().to_owned(),
            authorization: headers["authorization"].to_str().unwrap().to_owned(),
            body: if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&body).unwrap()
            },
        });
        axum::Json(response)
    }

    async fn spawn(app: axum::Router) -> (Url, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = format!("http://{}/", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (upstream, handle)
    }

    fn grants(upstream: Url) -> GrantsFile {
        GrantsFile {
            ask_user: None,
            agent_call_limits: Default::default(),
            background_calls: false,
            workload: daimyo_types::workload::Workload::Session(SESSION.parse().unwrap()),
            grants: vec![IssuedGrant::DaimyoApi {
                name: "daimyo_api".into(),
                upstream,
                token: SecretString::new(TOKEN),
            }],
            tool_policies: None,
            journal: None,
            memory: None,
            calls: vec![],
            swarm: None,
            session_alarms: false,
            org: None,
            sandboxes: Vec::new(),
            data_stores: Vec::new(),
            revoked: false,
            effective_grant_digest: None,
        }
    }

    #[tokio::test]
    async fn session_grants_identity_is_used_for_park_poll_and_audit() {
        let requests = Requests::default();
        let app = axum::Router::new()
            .route("/v1/sessions/{session}/tool-approvals", post(record))
            .route(
                "/v1/sessions/{session}/tool-approvals/{approval}",
                get(record),
            )
            .route("/v1/sessions/{session}/tool-calls", post(record))
            .with_state(requests.clone());
        let (upstream, server) = spawn(app).await;
        let api = ApprovalApi::from_grants(&grants(upstream)).unwrap();
        let args = json!({"path": "/workspace/example"});
        let approval = api
            .park(Some("mcp"), "read", &args, "ask", 60, None)
            .await
            .unwrap()
            .unwrap();
        let poll = api
            .poll(
                &approval,
                std::time::Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(poll.allows());
        api.audit(Some("mcp"), "read", "ask", ToolDecision::Allow, None)
            .await
            .unwrap();

        assert_eq!(
            *requests.lock().await,
            vec![
                RecordedRequest {
                    method: Method::POST,
                    path: format!("/v1/sessions/{SESSION}/tool-approvals"),
                    authorization: format!("Bearer {TOKEN}"),
                    body: json!({"server": "mcp", "tool": "read", "args": args, "policy": "ask", "timeoutSecs": 60}),
                },
                RecordedRequest {
                    method: Method::GET,
                    path: format!("/v1/sessions/{SESSION}/tool-approvals/approval"),
                    authorization: format!("Bearer {TOKEN}"),
                    body: Value::Null,
                },
                RecordedRequest {
                    method: Method::POST,
                    path: format!("/v1/sessions/{SESSION}/tool-calls"),
                    authorization: format!("Bearer {TOKEN}"),
                    body: json!({"server": "mcp", "tool": "read", "policy": "ask", "decision": "allow"}),
                },
            ]
        );
        server.abort();
    }

    #[tokio::test]
    async fn conflict_reports_no_running_turn_without_exposing_problem_body_or_args() {
        let app = axum::Router::new().route(
            "/v1/sessions/{session}/tool-approvals",
            post(|| async {
                (
                    StatusCode::CONFLICT,
                    axum::Json(json!({"detail": "private problem body"})),
                )
            }),
        );
        let (upstream, server) = spawn(app).await;
        let api = ApprovalApi::from_grants(&grants(upstream)).unwrap();
        let error = api
            .park(
                None,
                "read",
                &json!({"secret": "private argument"}),
                "ask",
                60,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "the approval API answered 409: session/task has no running turn"
        );
        assert!(!error.is_transient());
        let debug = format!("{error:?}");
        for secret in ["private problem body", "private argument", TOKEN] {
            assert!(!debug.contains(secret));
        }
        server.abort();
    }

    #[tokio::test]
    async fn an_oversize_park_is_refused_before_it_is_sent() {
        let requests = Requests::default();
        let app = axum::Router::new()
            .route("/v1/sessions/{session}/tool-approvals", post(record))
            .with_state(requests.clone());
        let (upstream, server) = spawn(app).await;
        let api = ApprovalApi::from_grants(&grants(upstream)).unwrap();
        let args = json!({"content": "private".repeat(TOOL_APPROVAL_BODY_LIMIT / 7 + 1)});
        let error = api
            .park(Some("devices"), "device_write_file", &args, "ask", 60, None)
            .await
            .unwrap_err();
        assert!(
            matches!(error, ApprovalError::TooLarge { size: Some(size) } if size > TOOL_APPROVAL_BODY_LIMIT)
        );
        assert!(!error.is_transient());
        let text = error.to_string();
        assert!(
            text.starts_with("the approval request was rejected: 413 payload too large"),
            "{text}"
        );
        assert!(
            text.contains(&format!("at most {TOOL_APPROVAL_BODY_LIMIT} bytes")),
            "{text}"
        );
        assert!(!text.contains("private"));
        assert!(requests.lock().await.is_empty(), "nothing was uploaded");
        server.abort();
    }

    #[tokio::test]
    async fn a_413_answer_reports_the_request_as_too_large() {
        let app = axum::Router::new().route(
            "/v1/sessions/{session}/tool-approvals",
            post(|| async { StatusCode::PAYLOAD_TOO_LARGE }),
        );
        let (upstream, server) = spawn(app).await;
        let api = ApprovalApi::from_grants(&grants(upstream)).unwrap();
        let error = api
            .park(None, "read", &json!({}), "ask", 60, None)
            .await
            .unwrap_err();
        assert!(matches!(error, ApprovalError::TooLarge { size: None }));
        assert!(!error.is_transient());
        assert!(
            error
                .to_string()
                .starts_with("the approval request was rejected: 413 payload too large"),
            "{error}"
        );
        server.abort();
    }
}
