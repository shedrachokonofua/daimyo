//! Daimyo API transport abstraction for workload runtimes.
//!
//! Both `daimyo-sidecar` and `daimyo-molecule` call the same Daimyo API
//! routes (`/v1/workload/parent`, `/v1/memory-stores/{store}:sync`,
//! `/v1/memory-stores/{store}:search`, `/v1/recall:search`, and child task
//! creation/following/cancellation). [`ApiEndpoint`] abstracts the single
//! difference: pod loopback (`127.0.0.1:15003`, where the sidecar proxy injects
//! the bearer token) vs. direct upstream URL + live bearer token.

use daimyo_types::contract::ports;
use serde_json::Value;
use url::Url;

/// How a workload reaches the Daimyo API.
#[derive(Clone, Debug)]
pub enum ApiEndpoint {
    /// Through the pod's loopback API proxy (`http://127.0.0.1:15003/`), which
    /// injects the workload's bearer token.
    Loopback,
    /// Directly to the upstream Daimyo API with an explicit bearer token.
    Direct {
        /// Base URL of the Daimyo API (e.g. `https://api.daimyo.example/`).
        base: Url,
        /// Bearer token for the workload.
        token: String,
    },
}

impl ApiEndpoint {
    /// Loopback API proxy endpoint (`http://127.0.0.1:15003/`).
    pub fn loopback() -> Self {
        Self::Loopback
    }

    /// Direct upstream API endpoint with bearer authentication.
    pub fn direct(base: Url, token: impl Into<String>) -> Self {
        Self::Direct {
            base,
            token: token.into(),
        }
    }

    /// Resolves a relative API path (with or without leading `/`) against this
    /// endpoint.
    pub fn url(&self, rel_path: &str) -> Result<Url, String> {
        let rel = rel_path.trim_start_matches('/');
        match self {
            Self::Loopback => {
                let port = ports::API;
                Url::parse(&format!("http://127.0.0.1:{port}/{rel}"))
                    .map_err(|err| format!("API URL: {err}"))
            }
            Self::Direct { base, .. } => base.join(rel).map_err(|err| format!("API URL: {err}")),
        }
    }

    /// Starts a `GET` request to `rel_path`, attaching bearer auth when direct.
    pub fn get(
        &self,
        client: &reqwest::Client,
        rel_path: &str,
    ) -> Result<reqwest::RequestBuilder, String> {
        let builder = client.get(self.url(rel_path)?);
        Ok(match self {
            Self::Loopback => builder,
            Self::Direct { token, .. } => builder.bearer_auth(token),
        })
    }

    /// Starts a `POST` request to `rel_path`, attaching bearer auth when direct.
    pub fn post(
        &self,
        client: &reqwest::Client,
        rel_path: &str,
    ) -> Result<reqwest::RequestBuilder, String> {
        let builder = client.post(self.url(rel_path)?);
        Ok(match self {
            Self::Loopback => builder,
            Self::Direct { token, .. } => builder.bearer_auth(token),
        })
    }

    /// Starts a `PATCH` request to `rel_path`, attaching bearer auth when direct.
    pub fn patch(
        &self,
        client: &reqwest::Client,
        rel_path: &str,
    ) -> Result<reqwest::RequestBuilder, String> {
        let builder = client.patch(self.url(rel_path)?);
        Ok(match self {
            Self::Loopback => builder,
            Self::Direct { token, .. } => builder.bearer_auth(token),
        })
    }

    /// Starts a `PUT` request to `rel_path`, attaching bearer auth when direct.
    pub fn put(
        &self,
        client: &reqwest::Client,
        rel_path: &str,
    ) -> Result<reqwest::RequestBuilder, String> {
        let builder = client.put(self.url(rel_path)?);
        Ok(match self {
            Self::Loopback => builder,
            Self::Direct { token, .. } => builder.bearer_auth(token),
        })
    }

    /// Starts a `DELETE` request to `rel_path`, attaching bearer auth when direct.
    pub fn delete(
        &self,
        client: &reqwest::Client,
        rel_path: &str,
    ) -> Result<reqwest::RequestBuilder, String> {
        let builder = client.delete(self.url(rel_path)?);
        Ok(match self {
            Self::Loopback => builder,
            Self::Direct { token, .. } => builder.bearer_auth(token),
        })
    }
}

/// Verifies a `reqwest::Response` is 2xx, surfacing only RFC 9457 Problem
/// `detail` (never response headers or raw bodies).
pub async fn checked_response(response: reqwest::Response) -> Result<reqwest::Response, String> {
    if let Err(err) = response.error_for_status_ref() {
        let message = err.to_string();
        let problem = response.json::<Value>().await.ok();
        return Err(
            match problem.as_ref().and_then(|value| value["detail"].as_str()) {
                Some(detail) => format!("{message}: {detail}"),
                None => message,
            },
        );
    }
    Ok(response)
}

/// Checks `response` for HTTP errors and decodes its JSON body.
pub async fn response_json(response: reqwest::Response) -> Result<Value, String> {
    checked_response(response)
        .await?
        .json()
        .await
        .map_err(|err| err.to_string())
}

/// Sends `request` and decodes its checked JSON response.
pub async fn api_json(request: reqwest::RequestBuilder) -> Result<Value, String> {
    let response = request.send().await.map_err(|err| err.to_string())?;
    response_json(response).await
}

/// The workload's active parent turn and persisted child-call counts from
/// `GET /v1/workload/parent`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentTurn {
    /// Active task or session turn id.
    pub task: String,
    /// Total child calls already persisted in this turn.
    pub total: u32,
    /// Currently running child calls persisted in this turn.
    pub concurrent: u32,
}

/// Fetches the workload's active parent turn and persisted child-call counts.
///
/// When `fallback_parent` is `Some(id)` (non-empty) and the API responds
/// `404 Not Found`, returns that fallback id with zero persisted counts.
pub async fn fetch_parent(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    fallback_parent: Option<&str>,
) -> Result<ParentTurn, String> {
    let response = endpoint
        .get(client, "v1/workload/parent")?
        .send()
        .await
        .map_err(|err| err.to_string())?;
    if response.status() == reqwest::StatusCode::NOT_FOUND
        && let Some(fallback) = fallback_parent.filter(|s| !s.is_empty())
    {
        return Ok(ParentTurn {
            task: fallback.to_owned(),
            total: 0,
            concurrent: 0,
        });
    }
    let body = response_json(response).await?;
    let total = body["childCalls"]["total"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .ok_or("parent response has no child-call total")?;
    let concurrent = body["childCalls"]["concurrent"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .ok_or("parent response has no child-call concurrency")?;
    let task = body["task"]
        .as_str()
        .map(str::to_owned)
        .ok_or("workload has no active parent turn")?;
    Ok(ParentTurn {
        task,
        total,
        concurrent,
    })
}

/// Looks up the workload's active turn task id via `GET /v1/workload/parent`
/// without exposing request URLs in transport errors.
pub async fn active_turn(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
) -> Result<String, String> {
    let response = endpoint
        .get(client, "v1/workload/parent")?
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    if !response.status().is_success() {
        return Err(format!("the API answered {}", response.status()));
    }
    let body: Value = response
        .json()
        .await
        .map_err(|error| error.without_url().to_string())?;
    body.get("task")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "the workload has no running turn".to_owned())
}
