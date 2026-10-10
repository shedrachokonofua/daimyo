//! The sidecar's client of the Daimyo API for tool approvals (§9.4).
//!
//! An `ask` decision parks the call on an approval through the task's own
//! Daimyo API grant (`POST /v1/tasks/{id}/tool-approvals`), polls it until it
//! resolves or expires, and every rule decision (`allow`, `deny`, `ask`) is
//! audited through `POST /v1/tasks/{id}/tool-calls`. The credential
//! never leaves the sidecar: the client sends the API grant's task token
//! itself, and the routes accept only the task's own token.
//!
//! A grants file without an API grant (the conformance kit's in-memory
//! grants) has no client, and the policy engine fails every `ask` closed.

use std::time::Duration;

use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::tool_policy::ToolDecision;
use serde_json::{Value, json};
use url::Url;

/// The most time one approval poll waits between reads (§9.4).
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// The HTTP timeout of one approval API call.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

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
    /// The task these approvals belong to.
    task: String,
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
            task: grants.task.to_string(),
            client: reqwest::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
                .expect("reqwest client builds"),
        })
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
    ) -> Result<Option<String>, ApprovalError> {
        let body = json!({
            "server": server,
            "tool": tool,
            "args": args,
            "policy": policy,
            "timeoutSecs": timeout_secs,
        });
        let response = self
            .post(&format!("/v1/tasks/{}/tool-approvals", self.task), &body)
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
    pub async fn poll(
        &self,
        approval: &str,
        deadline: std::time::Instant,
    ) -> Result<ApprovalPoll, ApprovalError> {
        loop {
            let response = self
                .get(&format!(
                    "/v1/tasks/{}/tool-approvals/{approval}",
                    self.task
                ))
                .await?;
            let poll: ApprovalPoll = response.json().await.map_err(ApprovalError::Transport)?;
            if !poll.is_open() || std::time::Instant::now() >= deadline {
                return Ok(poll);
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// Audits one rule decision (§9.4): every `allow` and `deny` a policy
    /// produced is an audit record naming the policy.
    pub async fn audit(
        &self,
        server: Option<&str>,
        tool: &str,
        policy: &str,
        decision: ToolDecision,
    ) -> Result<(), ApprovalError> {
        let body = json!({
            "server": server,
            "tool": tool,
            "policy": policy,
            "decision": decision.as_str(),
        });
        self.post(&format!("/v1/tasks/{}/tool-calls", self.task), &body)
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
    /// The API's answer was not the shape the sidecar reads.
    #[error("the approval API's answer was not the expected shape")]
    Shape,
}
