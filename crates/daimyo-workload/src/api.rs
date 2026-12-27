//! Daimyo API transport abstraction for workload runtimes.
//!
//! Both `daimyo-sidecar` and `daimyo-molecule` call the same Daimyo API
//! routes (`/v1/workload/parent`, `/v1/memory-stores/{store}:sync`,
//! `/v1/memory-stores/{store}:search`, `/v1/recall:search`, and child task
//! creation/following/cancellation). [`ApiEndpoint`] abstracts the single
//! difference: pod loopback (`127.0.0.1:15003`, where the sidecar proxy injects
//! the bearer token) vs. direct upstream URL + live bearer token.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_types::contract::ports;
use serde_json::Value;
use url::Url;

/// Upper bound applied to parsed `Retry-After` directives so an extreme or
/// malformed server header cannot stall callers indefinitely.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);

/// Typed error produced by [`checked_api_response`], [`response_api_json`],
/// and [`api_request_json`].
///
/// Preserves the HTTP status code and any bounded `Retry-After` wait emitted
/// on `429` or `503` responses, while keeping formatted error text limited to
/// the status summary, optional RFC 9457 `detail`, and optional numeric wait
/// (never arbitrary response headers or raw bodies).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApiError {
    /// The HTTP request failed before a response was received.
    Transport {
        /// Human-readable error message without request URLs.
        message: String,
        /// Whether retrying an idempotent request is worthwhile (false for
        /// local request-builder failures).
        retryable: bool,
    },
    /// The server answered with a non-2xx HTTP status.
    Http {
        /// HTTP status code returned by the server.
        status: reqwest::StatusCode,
        /// Status summary matching `reqwest::Error::to_string()`.
        message: String,
        /// Optional RFC 9457 problem `detail` member.
        detail: Option<String>,
        /// Optional bounded retry delay parsed from the `Retry-After` header
        /// or RFC 9457 `retry_after` member (populated only for `429`/`503`).
        retry_after: Option<Duration>,
    },
    /// A 2xx response body failed to decode as JSON.
    Decode(String),
}

impl ApiError {
    /// The HTTP status code when the server returned a response.
    pub fn status(&self) -> Option<reqwest::StatusCode> {
        match self {
            Self::Http { status, .. } => Some(*status),
            Self::Transport { .. } | Self::Decode(_) => None,
        }
    }

    /// The bounded `Retry-After` duration when the server returned one on a
    /// retryable status (`429` or `503`).
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Http { retry_after, .. } => *retry_after,
            Self::Transport { .. } | Self::Decode(_) => None,
        }
    }

    /// Whether the HTTP status itself is a retryable capacity/availability
    /// response (`429 Too Many Requests` or `503 Service Unavailable`).
    pub fn is_retryable_status(&self) -> bool {
        matches!(
            self,
            Self::Http {
                status: reqwest::StatusCode::TOO_MANY_REQUESTS
                    | reqwest::StatusCode::SERVICE_UNAVAILABLE,
                ..
            }
        )
    }

    /// Whether retrying a request **without** an `Idempotency-Key` is safe.
    ///
    /// True only for `429 Too Many Requests` (pre-commit quota/rate gate).
    /// `503 Service Unavailable` — even when carrying `Retry-After` — is not
    /// safe to retry unkeyed: `ApiError` does not know the HTTP method, and
    /// `daimyo-sandbox` attaches `retry_after` to every `Unavailable` error,
    /// including post-commit failures (`tx.commit()`, `mark_ready()`, pod
    /// launch, and post-launch `sandboxes::get()`). Attach an
    /// `Idempotency-Key` (see [`Self::is_safe_idempotent_retry`]) to retry
    /// `503` or transport failures safely.
    pub fn is_safe_unkeyed_retry(&self) -> bool {
        matches!(
            self,
            Self::Http {
                status: reqwest::StatusCode::TOO_MANY_REQUESTS,
                ..
            }
        )
    }

    /// Whether retrying a request protected by an `Idempotency-Key` is safe.
    ///
    /// Covers `429`, any `503`, and transient transport failures (such as
    /// lost replies or timeouts). Permanent client/server statuses (`400`,
    /// `401`, `403`, `404`, `409`, `422`, `500`, etc.) return `false`.
    pub fn is_safe_idempotent_retry(&self) -> bool {
        self.is_retryable_status()
            || matches!(
                self,
                Self::Transport {
                    retryable: true,
                    ..
                }
            )
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport { message, .. } | Self::Decode(message) => f.write_str(message),
            Self::Http {
                message,
                detail,
                retry_after,
                ..
            } => {
                f.write_str(message)?;
                if let Some(detail) = detail {
                    write!(f, ": {detail}")?;
                }
                if let Some(wait) = retry_after {
                    let secs = wait.as_millis().div_ceil(1000) as u64;
                    write!(f, " (retry after {secs}s)")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ApiError {}

/// Parses an RFC 9110 §10.2.3 `Retry-After` value (integer delay-seconds or
/// IMF-fixdate HTTP-date) relative to the current UTC clock, bounded to
/// [`MAX_RETRY_AFTER`].
pub fn parse_retry_after(raw: &str) -> Option<Duration> {
    parse_retry_after_at(raw, Utc::now())
}

/// Parses an RFC 9110 §10.2.3 `Retry-After` value relative to `now`, bounded
/// to [`MAX_RETRY_AFTER`].
pub fn parse_retry_after_at(raw: &str, now: DateTime<Utc>) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let secs = trimmed.parse::<u64>().unwrap_or(u64::MAX);
        return Some(Duration::from_secs(secs).min(MAX_RETRY_AFTER));
    }
    let target = DateTime::parse_from_rfc2822(trimmed).ok()?;
    let delta = target.with_timezone(&Utc).signed_duration_since(now);
    if delta <= chrono::TimeDelta::zero() {
        return Some(Duration::ZERO);
    }
    let duration = delta.to_std().unwrap_or(MAX_RETRY_AFTER);
    Some(duration.min(MAX_RETRY_AFTER))
}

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

/// Verifies a `reqwest::Response` is 2xx, returning a typed [`ApiError`]
/// that preserves the HTTP status, RFC 9457 Problem `detail`, and bounded
/// `Retry-After` timing for `429`/`503` responses (never arbitrary response
/// headers or raw bodies).
pub async fn checked_api_response(
    response: reqwest::Response,
) -> Result<reqwest::Response, ApiError> {
    if let Err(err) = response.error_for_status_ref() {
        let status = response.status();
        let message = err.to_string();
        let retry_eligible = matches!(
            status,
            reqwest::StatusCode::TOO_MANY_REQUESTS | reqwest::StatusCode::SERVICE_UNAVAILABLE
        );
        let retry_header = retry_eligible
            .then(|| {
                response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(parse_retry_after)
            })
            .flatten();
        let problem = response.json::<Value>().await.ok();
        let detail = problem
            .as_ref()
            .and_then(|value| value["detail"].as_str())
            .map(str::to_owned);
        let retry_after = if retry_eligible {
            retry_header.or_else(|| {
                problem
                    .as_ref()
                    .and_then(|value| value["retry_after"].as_u64())
                    .map(|secs| Duration::from_secs(secs).min(MAX_RETRY_AFTER))
            })
        } else {
            None
        };
        return Err(ApiError::Http {
            status,
            message,
            detail,
            retry_after,
        });
    }
    Ok(response)
}

/// Verifies a `reqwest::Response` is 2xx, surfacing only RFC 9457 Problem
/// `detail` and any bounded `Retry-After` wait on `429`/`503` (never
/// arbitrary response headers or raw bodies).
pub async fn checked_response(response: reqwest::Response) -> Result<reqwest::Response, String> {
    checked_api_response(response)
        .await
        .map_err(|err| err.to_string())
}

/// Checks `response` for HTTP errors and decodes its JSON body, preserving
/// typed [`ApiError`] information.
pub async fn response_api_json(response: reqwest::Response) -> Result<Value, ApiError> {
    checked_api_response(response)
        .await?
        .json()
        .await
        .map_err(|err| ApiError::Decode(err.without_url().to_string()))
}

/// Checks `response` for HTTP errors and decodes its JSON body.
pub async fn response_json(response: reqwest::Response) -> Result<Value, String> {
    response_api_json(response)
        .await
        .map_err(|err| err.to_string())
}

/// Sends `request` and decodes its checked JSON response, preserving typed
/// [`ApiError`] information.
pub async fn api_request_json(request: reqwest::RequestBuilder) -> Result<Value, ApiError> {
    let response = request.send().await.map_err(|err| ApiError::Transport {
        retryable: !err.is_builder(),
        message: err.without_url().to_string(),
    })?;
    response_api_json(response).await
}

/// Sends `request` and decodes its checked JSON response.
pub async fn api_json(request: reqwest::RequestBuilder) -> Result<Value, String> {
    api_request_json(request)
        .await
        .map_err(|err| err.to_string())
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

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn single_response(raw_response: String) -> (ApiEndpoint, reqwest::Client) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(raw_response.as_bytes()).await;
        });
        (
            ApiEndpoint::direct(Url::parse(&format!("http://{addr}/")).unwrap(), "tok"),
            reqwest::Client::new(),
        )
    }

    fn raw_response(status: &str, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\n\
             Content-Type: application/problem+json\r\n\
             {headers}\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn parse_retry_after_handles_seconds_dates_invalid_and_bounds() {
        let now = DateTime::parse_from_rfc3339("2026-12-27T18:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        assert_eq!(parse_retry_after_at("0", now), Some(Duration::ZERO));
        assert_eq!(
            parse_retry_after_at(" 30 ", now),
            Some(Duration::from_secs(30))
        );
        assert_eq!(parse_retry_after_at("9999", now), Some(MAX_RETRY_AFTER));
        assert_eq!(
            parse_retry_after_at("999999999999999999999999999", now),
            Some(MAX_RETRY_AFTER)
        );

        assert_eq!(parse_retry_after_at("", now), None);
        assert_eq!(parse_retry_after_at("   ", now), None);
        assert_eq!(parse_retry_after_at("-5", now), None);
        assert_eq!(parse_retry_after_at("+5", now), None);
        assert_eq!(parse_retry_after_at("not-a-date", now), None);

        assert_eq!(
            parse_retry_after_at("Sun, 27 Dec 2026 18:00:45 GMT", now),
            Some(Duration::from_secs(45))
        );
        assert_eq!(
            parse_retry_after_at("Sun, 27 Dec 2026 17:59:00 GMT", now),
            Some(Duration::ZERO)
        );
        assert_eq!(
            parse_retry_after_at("Mon, 28 Dec 2026 18:00:00 GMT", now),
            Some(MAX_RETRY_AFTER)
        );
    }

    #[tokio::test]
    async fn checked_api_response_preserves_429_retry_after_header_and_body_fallback() {
        let (ep, client) = single_response(raw_response(
            "429 Too Many Requests",
            "Retry-After: 45\r\n",
            r#"{"title":"Quota exceeded","detail":"full","retry_after":30}"#,
        ))
        .await;
        let err = api_request_json(ep.post(&client, "v1/orgs/p/sandboxes").unwrap())
            .await
            .expect_err("429 must fail");
        assert_eq!(err.status(), Some(StatusCode::TOO_MANY_REQUESTS));
        assert_eq!(err.retry_after(), Some(Duration::from_secs(45)));
        assert!(err.is_retryable_status());
        assert!(err.is_safe_unkeyed_retry());
        assert!(err.is_safe_idempotent_retry());
        let text = err.to_string();
        assert!(text.contains("full"));
        assert!(text.contains("retry after 45s"));

        // Body fallback when a proxy strips the Retry-After header.
        let (ep2, client2) = single_response(raw_response(
            "429 Too Many Requests",
            "",
            r#"{"title":"Quota exceeded","retry_after":20}"#,
        ))
        .await;
        let err2 = api_request_json(ep2.post(&client2, "v1/orgs/p/sandboxes").unwrap())
            .await
            .expect_err("429 must fail");
        assert_eq!(err2.status(), Some(StatusCode::TOO_MANY_REQUESTS));
        assert_eq!(err2.retry_after(), Some(Duration::from_secs(20)));
        assert!(err2.is_safe_unkeyed_retry());
    }

    #[tokio::test]
    async fn checked_api_response_distinguishes_named_503_bare_503_403_and_400() {
        let (ep, client) = single_response(raw_response(
            "503 Service Unavailable",
            "Retry-After: 60\r\n",
            r#"{"title":"Unavailable","detail":"unschedulable","retry_after":60}"#,
        ))
        .await;
        let err = api_request_json(ep.post(&client, "v1/orgs/p/sandboxes").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err.status(), Some(StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(err.retry_after(), Some(Duration::from_secs(60)));
        assert!(!err.is_safe_unkeyed_retry());
        assert!(err.is_safe_idempotent_retry());

        let (ep_bare, client_bare) =
            single_response(raw_response("503 Service Unavailable", "", "")).await;
        let err_bare = api_request_json(ep_bare.post(&client_bare, "v1/orgs/p/sandboxes").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err_bare.status(), Some(StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(err_bare.retry_after(), None);
        assert!(!err_bare.is_safe_unkeyed_retry());
        assert!(err_bare.is_safe_idempotent_retry());

        let (ep_403, client_403) = single_response(raw_response(
            "403 Forbidden",
            "Retry-After: 30\r\n",
            r#"{"title":"Policy denied","detail":"cedar denied"}"#,
        ))
        .await;
        let err_403 = api_request_json(ep_403.post(&client_403, "v1/orgs/p/sandboxes").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err_403.status(), Some(StatusCode::FORBIDDEN));
        assert_eq!(err_403.retry_after(), None);
        assert!(!err_403.is_retryable_status());
        assert!(!err_403.is_safe_unkeyed_retry());
        assert!(!err_403.is_safe_idempotent_retry());
        assert!(err_403.to_string().contains("cedar denied"));

        let (ep_400, client_400) = single_response(raw_response(
            "400 Bad Request",
            "",
            r#"{"title":"Image not allowed","detail":"digest required"}"#,
        ))
        .await;
        let err_400 = api_request_json(ep_400.post(&client_400, "v1/orgs/p/sandboxes").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err_400.status(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(err_400.retry_after(), None);
        assert!(!err_400.is_retryable_status());
        assert!(!err_400.is_safe_unkeyed_retry());
        assert!(!err_400.is_safe_idempotent_retry());
        assert!(err_400.to_string().contains("digest required"));
    }
}
