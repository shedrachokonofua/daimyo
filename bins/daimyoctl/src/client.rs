//! HTTP client for the Daimyo API used by `daimyoctl`.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde_json::Value;

/// How long [`Client::follow`] keeps reconnecting without a new frame.
const FOLLOW_STALL: Duration = Duration::from_secs(300);
/// First and largest delay between [`Client::follow`] reconnects.
const FOLLOW_BACKOFF_MIN: Duration = Duration::from_millis(500);
const FOLLOW_BACKOFF_MAX: Duration = Duration::from_secs(10);

/// Where the CLI finds the server and its token.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Base URL of the Daimyo API, e.g. `http://127.0.0.1:8080`.
    pub server: String,
    /// Bearer token, or `None` when the CLI should read the cached one.
    pub token: Option<String>,
}

/// A minimal client for the M1 routes.
#[derive(Clone, Debug)]
pub struct Client {
    http: reqwest::Client,
    server: String,
    token: Option<String>,
}

impl Client {
    /// Builds a client from `config`.
    pub fn new(config: ClientConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(300))
            .build()
            .context("the http client could not be built")?;
        Ok(Self {
            http,
            server: config.server.trim_end_matches('/').to_owned(),
            token: config.token,
        })
    }

    /// `GET {path}` and decode the JSON body.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let builder = match &self.token {
            Some(token) => self.http.get(self.url(path)).bearer_auth(token),
            None => self.http.get(self.url(path)),
        };
        let response = builder.send().await.context("the request failed")?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            bail!("the api returned {status}: {body}");
        }
        decode(response).await
    }

    /// `POST {path}` with an optional JSON body and decode the JSON response.
    pub async fn post<T: DeserializeOwned>(&self, path: &str, body: Option<&Value>) -> Result<T> {
        self.post_with_key(path, body, "").await
    }

    /// `POST {path}` with a body and an `Idempotency-Key` header.
    pub async fn post_with_key<T: DeserializeOwned>(
        &self,
        path: &str,
        body: Option<&Value>,
        key: &str,
    ) -> Result<T> {
        let mut request = self.http.post(self.url(path));
        if let Some(body) = body {
            request = request.json(body);
        }
        if !key.is_empty() {
            request = request.header("idempotency-key", key);
        }
        let response = self.request(request).await?;
        decode(response).await
    }

    /// `POST {path}` with an optional JSON body, ignoring the response body.
    ///
    /// For routes that answer `204`, where there is no JSON to decode.
    pub async fn post_empty(&self, path: &str, body: Option<&Value>) -> Result<()> {
        let mut request = self.http.post(self.url(path));
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = self.request(request).await?;
        let _ = response.bytes().await;
        Ok(())
    }

    /// `PUT {path}` with a JSON body, decoding the JSON response.
    pub async fn put<T: DeserializeOwned>(&self, path: &str, body: &Value) -> Result<T> {
        let response = self
            .request(self.http.put(self.url(path)).json(body))
            .await?;
        decode(response).await
    }

    /// `PATCH {path}` with a JSON merge patch, decoding the JSON response.
    pub async fn patch<T: DeserializeOwned>(&self, path: &str, body: &Value) -> Result<T> {
        let response = self
            .request(self.http.patch(self.url(path)).json(body))
            .await?;
        decode(response).await
    }

    /// `PUT {path}` with raw bytes (files, archives).
    pub async fn put_bytes(&self, path: &str, body: Vec<u8>) -> Result<()> {
        let request = self.http.put(self.url(path)).body(body);
        self.request(request).await?;
        Ok(())
    }

    /// `PUT {path}` with a raw text body, decoding the JSON response.
    pub async fn put_text<T: DeserializeOwned>(&self, path: &str, body: Vec<u8>) -> Result<T> {
        let request = self
            .http
            .put(self.url(path))
            .header("content-type", "text/plain")
            .body(body);
        let response = self.request(request).await?;
        decode(response).await
    }

    /// `GET {path}` returning the raw bytes (files, archives).
    pub async fn get_bytes(&self, path: &str) -> Result<Vec<u8>> {
        let response = self.request(self.http.get(self.url(path))).await?;
        response
            .bytes()
            .await
            .context("the response body could not be read")
            .map(|bytes| bytes.to_vec())
    }

    /// `DELETE {path}`, expecting 204 or 200 with an empty body.
    pub async fn delete(&self, path: &str) -> Result<()> {
        let response = self.request(self.http.delete(self.url(path))).await?;
        let _ = response.bytes().await;
        Ok(())
    }

    /// `DELETE {path}`, decoding the JSON response.
    pub async fn delete_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self.request(self.http.delete(self.url(path))).await?;
        decode(response).await
    }

    /// Streams the SSE body of an exec request, invoking `on_event` per frame.
    ///
    /// `body` is the JSON exec request; the server closes the stream after
    /// the `exit` event.
    pub async fn post_sse<F>(&self, path: &str, body: &Value, mut on_event: F) -> Result<()>
    where
        F: FnMut(&str, &Value),
    {
        let response = self
            .request(self.http.post(self.url(path)).json(body))
            .await?;
        Self::sse_loop(response, |_id, event, data| on_event(event, data)).await
    }

    /// Streams an `/events` endpoint (from `after`, when set) until
    /// `on_event` reports a terminal frame.
    ///
    /// A server restart (rolling update, a killed replica) severs the SSE
    /// stream while the task carries on under another replica (§8.4), so a
    /// stream that ends or fails before the terminal frame is resumed with
    /// `?after=<last id>`: no event is lost or printed twice. Connection
    /// failures and 5xx responses are retried; any other status fails at
    /// once. Gives up after [`FOLLOW_STALL`] without a new frame.
    pub async fn follow<F>(&self, path: &str, after: Option<i64>, mut on_event: F) -> Result<()>
    where
        F: FnMut(i64, &str, &Value) -> bool,
    {
        let mut after = after;
        let mut done = false;
        let mut last_progress = Instant::now();
        let mut backoff = FOLLOW_BACKOFF_MIN;
        loop {
            let url = match after {
                Some(after) => format!("{path}?after={after}"),
                None => path.to_owned(),
            };
            let mut progressed = false;
            let error = match self.send_retryable(self.http.get(self.url(&url))).await? {
                Ok(response) => Self::sse_loop(response, |id, event, data| {
                    if done {
                        return;
                    }
                    if id > 0 {
                        after = Some(id);
                    }
                    progressed = true;
                    done = on_event(id, event, data);
                })
                .await
                .err(),
                Err(error) => Some(error),
            };
            if done {
                return Ok(());
            }
            if progressed {
                last_progress = Instant::now();
                backoff = FOLLOW_BACKOFF_MIN;
            }
            if last_progress.elapsed() >= FOLLOW_STALL {
                let reason = error.map_or_else(
                    || "the server kept closing the stream".to_owned(),
                    |error| format!("{error:#}"),
                );
                bail!(
                    "the event stream {path} made no progress for {}s: {reason}",
                    FOLLOW_STALL.as_secs()
                );
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(FOLLOW_BACKOFF_MAX);
        }
    }

    /// Parses the SSE body of `response`, invoking `on_event` per frame.
    async fn sse_loop<F>(response: reqwest::Response, mut on_event: F) -> Result<()>
    where
        F: FnMut(i64, &str, &Value),
    {
        let mut stream = response.bytes_stream();
        let mut buffer = String::new();
        let mut id: Option<i64> = None;
        let mut event = String::new();
        let mut data = String::new();
        use futures::StreamExt;

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.context("the event stream failed")?;
            buffer.push_str(&String::from_utf8_lossy(&chunk));
            while let Some(line) = take_line(&mut buffer) {
                if line.is_empty() {
                    if !data.is_empty()
                        && let Ok(value) = serde_json::from_str::<Value>(&data)
                    {
                        on_event(id.unwrap_or_default(), &event, &value);
                    }
                    id = None;
                    event.clear();
                    data.clear();
                    continue;
                }
                if let Some(rest) = line.strip_prefix("id:") {
                    id = rest.trim().parse().ok();
                } else if let Some(rest) = line.strip_prefix("event:") {
                    event = rest.trim().to_owned();
                } else if let Some(rest) = line.strip_prefix("data:") {
                    if !data.is_empty() {
                        data.push('\n');
                    }
                    data.push_str(rest.trim_start());
                }
            }
        }
        Ok(())
    }

    /// Sends a request, attaching the bearer token.
    async fn request(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        match self.send_retryable(request).await? {
            Ok(response) => Ok(response),
            Err(error) => Err(error),
        }
    }

    /// Sends `request` with the bearer token. `Ok(Err(_))` is a retryable
    /// failure (no connection, or a 5xx while a replica restarts); `Err(_)`
    /// is final (any other non-success status).
    async fn send_retryable(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<Result<reqwest::Response>> {
        let request = match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        };
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => return Ok(Err(anyhow::Error::new(error).context("the request failed"))),
        };
        let status = response.status();
        if status.is_success() {
            return Ok(Ok(response));
        }
        let body = response.text().await.unwrap_or_default();
        let error = anyhow::anyhow!("the api returned {status}: {body}");
        if status.is_server_error() {
            Ok(Err(error))
        } else {
            Err(error)
        }
    }

    /// The absolute URL for `path`.
    fn url(&self, path: &str) -> String {
        format!("{}{}", self.server, path)
    }
}

/// Whether a task event frame is the task's terminal state (§8.1).
pub fn task_frame_is_terminal(event_type: &str, data: &Value) -> bool {
    event_type == daimyo_types::events::TASK_STATE_V1
        && frame_state(data)
            .and_then(|state| state.parse::<daimyo_types::task::TaskState>().ok())
            .is_some_and(daimyo_types::task::TaskState::is_terminal)
}

/// Whether a workflow event frame is the workflow run's terminal state (§11.4).
pub fn workflow_frame_is_terminal(event_type: &str, data: &Value) -> bool {
    // The server ends the stream on these states too (daimyo-events stream.rs).
    const TERMINAL: [&str; 4] = ["succeeded", "failed", "canceled", "timed_out"];
    event_type == daimyo_types::events::WORKFLOW_RUN_V1
        && frame_state(data).is_some_and(|state| TERMINAL.contains(&state))
}

/// The `state` of a state-event frame (`data.state` of the CloudEvent).
pub fn frame_state(data: &Value) -> Option<&str> {
    data.get("data")?.get("state")?.as_str()
}

/// Decodes a JSON body into `T`.
async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T> {
    let status = response.status();
    let text = response
        .text()
        .await
        .context("the response body could not be read")?;
    if !status.is_success() {
        bail!("the api returned {status}: {text}");
    }
    serde_json::from_str(&text).context("the response body was not the expected shape")
}

/// Removes and returns the first complete line of `buffer`.
fn take_line(buffer: &mut String) -> Option<String> {
    let index = buffer.find('\n')?;
    let line = buffer[..index].trim_end_matches('\r').to_owned();
    buffer.drain(..=index);
    Some(line)
}

/// The cached token file, `~/.config/daimyoctl/token`.
pub fn token_path() -> Result<PathBuf> {
    let home = std::env::var("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".config/daimyoctl/token"))
}

/// Reads the cached token, when one exists.
pub fn cached_token() -> Result<Option<String>> {
    let path = token_path()?;
    match std::fs::read_to_string(&path) {
        Ok(text) => Ok(Some(text.trim().to_owned())),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).context("the cached token could not be read"),
    }
}

/// Writes `token` to the cache with owner-only permissions.
pub fn store_token(token: &str) -> Result<()> {
    let path = token_path()?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).context("the config directory could not be created")?;
    }
    std::fs::write(&path, token).context("the token could not be written")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .context("the token file permissions could not be set")?;
    }
    Ok(())
}
