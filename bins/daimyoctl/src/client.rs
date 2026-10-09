//! HTTP client for the Daimyo API used by `daimyoctl`.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde_json::Value;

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

    /// `PUT {path}` with raw bytes (files, archives).
    pub async fn put_bytes(&self, path: &str, body: Vec<u8>) -> Result<()> {
        let request = self.http.put(self.url(path)).body(body);
        self.request(request).await?;
        Ok(())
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

    /// Streams the SSE body of `path`, invoking `on_event` for every frame.
    ///
    /// Returns when the server closes the stream, which happens after the
    /// run's terminal event.
    pub async fn events<F>(&self, path: &str, on_event: F) -> Result<()>
    where
        F: FnMut(i64, &str, &Value),
    {
        let response = self.request(self.http.get(self.url(path))).await?;
        Self::sse_loop(response, on_event).await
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
        let request = match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        };
        let response = request.send().await.context("the request failed")?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            bail!("the api returned {status}: {body}");
        }
        Ok(response)
    }

    /// The absolute URL for `path`.
    fn url(&self, path: &str) -> String {
        format!("{}{}", self.server, path)
    }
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
