//! HTTP client for the Daimyo API used by `daimyoctl`.

use std::io::{ErrorKind, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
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
    ///
    /// `Some` is an explicit token (`--token` or `DAIMYO_TOKEN`) and is used
    /// as-is. `None` reads the credentials cache, refreshing it when the
    /// access token is near expiry.
    pub token: Option<String>,
    /// Directory holding `credentials.json` and the legacy `token` file.
    /// `None` is `~/.config/daimyoctl`. Tests pass a private directory.
    pub config_dir: Option<PathBuf>,
}

/// A minimal client for the M1 routes.
#[derive(Clone, Debug)]
pub struct Client {
    http: reqwest::Client,
    server: String,
    /// `Some` means the caller supplied a token and the cache must not be
    /// consulted. `None` means each request resolves the cache.
    token: Option<String>,
    config_dir: Option<PathBuf>,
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
            config_dir: config.config_dir,
        })
    }

    /// The bearer token for the next request.
    ///
    /// An explicit token bypasses the cache. Otherwise the credentials file
    /// (or the legacy token file) is read, and a refresh token is used when
    /// the access token expires within [`REFRESH_SKEW`].
    async fn bearer(&self) -> Result<Option<String>> {
        match &self.token {
            Some(token) => Ok(Some(token.clone())),
            None => access_token(&self.http, self.config_dir.as_deref()).await,
        }
    }

    /// `GET {path}` and decode the JSON body.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let builder = match self.bearer().await? {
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
        let request = match self.bearer().await? {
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

/// How close to expiry an access token is refreshed before use.
const REFRESH_SKEW: Duration = Duration::from_secs(60);

/// OIDC client credentials cached by `daimyoctl login`.
///
/// Stored at `~/.config/daimyoctl/credentials.json` (mode 0600). The legacy
/// file `~/.config/daimyoctl/token` is still read when this record is absent.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Credentials {
    /// Current access token.
    pub access_token: String,
    /// Refresh token, when the issuer granted `offline_access`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    /// Token endpoint used to refresh.
    pub token_endpoint: String,
    /// OIDC client id the tokens were issued to.
    pub client_id: String,
    /// Issuer the device flow authenticated against.
    pub issuer: String,
    /// Unix seconds when `access_token` expires. Absent means unknown, and
    /// the token is used until the API rejects it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

impl Credentials {
    /// Whether `access_token` expires within [`REFRESH_SKEW`].
    fn needs_refresh(&self, now: SystemTime) -> bool {
        let Some(expires_at) = self.expires_at else {
            return false;
        };
        let now = system_unix_secs(now);
        expires_at.saturating_sub(now) <= REFRESH_SKEW.as_secs()
    }
}

/// Unix seconds since the epoch for `time`.
fn system_unix_secs(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The config directory, `~/.config/daimyoctl`, unless `dir` overrides it.
fn config_dir(dir: Option<&std::path::Path>) -> Result<PathBuf> {
    if let Some(dir) = dir {
        return Ok(dir.to_path_buf());
    }
    let home = std::env::var("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".config/daimyoctl"))
}

/// The cached token file, `~/.config/daimyoctl/token`.
pub fn token_path() -> Result<PathBuf> {
    Ok(config_dir(None)?.join("token"))
}

/// The credentials file, `~/.config/daimyoctl/credentials.json`.
pub fn credentials_path() -> Result<PathBuf> {
    Ok(config_dir(None)?.join("credentials.json"))
}

/// Reads the cached access token, when one exists.
///
/// The credentials file wins over the legacy bare-token file. This does not
/// refresh; [`access_token`] does that before a request.
pub fn cached_token() -> Result<Option<String>> {
    cached_token_in(None)
}

/// [`cached_token`] reading `dir` instead of `~/.config/daimyoctl`.
pub fn cached_token_in(dir: Option<&std::path::Path>) -> Result<Option<String>> {
    if let Some(credentials) = read_credentials_in(dir)? {
        return Ok(Some(credentials.access_token));
    }
    read_legacy_token(dir)
}

/// Reads the legacy bare-token file, when one exists.
fn read_legacy_token(dir: Option<&std::path::Path>) -> Result<Option<String>> {
    let path = config_dir(dir)?.join("token");
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let text = text.trim().to_owned();
            if text.is_empty() {
                Ok(None)
            } else {
                Ok(Some(text))
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).context("the cached token could not be read"),
    }
}

/// Reads the credentials file, when one exists.
pub fn read_credentials() -> Result<Option<Credentials>> {
    read_credentials_in(None)
}

/// [`read_credentials`] reading `dir` instead of `~/.config/daimyoctl`.
pub fn read_credentials_in(dir: Option<&std::path::Path>) -> Result<Option<Credentials>> {
    let path = config_dir(dir)?.join("credentials.json");
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let credentials = serde_json::from_str(&text)
                .context("the cached credentials were not the expected shape")?;
            Ok(Some(credentials))
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).context("the cached credentials could not be read"),
    }
}

/// Writes `credentials` atomically (temp file, mode 0600, then rename).
pub fn store_credentials(credentials: &Credentials) -> Result<()> {
    store_credentials_in(credentials, None)
}

/// [`store_credentials`] writing into `dir` instead of `~/.config/daimyoctl`.
pub fn store_credentials_in(
    credentials: &Credentials,
    dir: Option<&std::path::Path>,
) -> Result<()> {
    let path = config_dir(dir)?.join("credentials.json");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).context("the config directory could not be created")?;
    }
    let bytes =
        serde_json::to_vec_pretty(credentials).context("the credentials could not be encoded")?;
    let mut temp = path.clone();
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("credentials.json");
    temp.set_file_name(format!(".{name}.{}.tmp", std::process::id()));
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)
            .context("the credentials file could not be written")?;
        restrict_owner_only(&temp)?;
        file.write_all(&bytes)
            .context("the credentials file could not be written")?;
        file.write_all(b"\n")
            .context("the credentials file could not be written")?;
    }
    std::fs::rename(&temp, &path).context("the credentials file could not be replaced")?;
    restrict_owner_only(&path)?;
    Ok(())
}

/// Writes `token` to the legacy cache with owner-only permissions.
pub fn store_token(token: &str) -> Result<()> {
    let path = token_path()?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).context("the config directory could not be created")?;
    }
    std::fs::write(&path, token).context("the token could not be written")?;
    restrict_owner_only(&path)?;
    Ok(())
}

/// Sets `path` to mode 0600 on Unix.
fn restrict_owner_only(path: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .context("the credentials file permissions could not be set")?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// The access token to send, refreshing the cache when it is near expiry.
///
/// An explicit `--token` / `DAIMYO_TOKEN` never reaches here. The refresh
/// request itself runs without the lock (a slow issuer must not stall every
/// other command). The lock covers only the re-read and the rename: if
/// another process already rotated the refresh token, this one discards its
/// result and uses the stored record.
pub async fn access_token(
    http: &reqwest::Client,
    dir: Option<&std::path::Path>,
) -> Result<Option<String>> {
    let Some(credentials) = read_credentials_in(dir)? else {
        return read_legacy_token(dir);
    };
    if credentials.refresh_token.is_none() || !credentials.needs_refresh(SystemTime::now()) {
        return Ok(Some(credentials.access_token));
    }
    let refreshed = refresh_credentials(http, &credentials).await?;
    let _guard = credentials_lock(dir)?;
    let Some(current) = read_credentials_in(dir)? else {
        return read_legacy_token(dir);
    };
    if current.refresh_token != credentials.refresh_token {
        return Ok(Some(current.access_token));
    }
    store_credentials_in(&refreshed, dir)?;
    Ok(Some(refreshed.access_token))
}

/// Exchanges `credentials.refresh_token` and returns the rotated record.
async fn refresh_credentials(
    http: &reqwest::Client,
    credentials: &Credentials,
) -> Result<Credentials> {
    let refresh_token = credentials
        .refresh_token
        .as_deref()
        .context("the cached credentials have no refresh token")?;
    let response = http
        .post(&credentials.token_endpoint)
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", credentials.client_id.as_str()),
        ])
        .send()
        .await
        .context("the token refresh request failed")?;
    let status = response.status();
    let body: Value = response.json().await.unwrap_or(Value::Null);
    if body.get("error").and_then(Value::as_str) == Some("invalid_grant") {
        bail!("the cached login has expired or was revoked; run `daimyoctl login` again");
    }
    if !status.is_success() {
        let error = body
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("the issuer rejected the refresh");
        bail!("the token refresh failed: {error}");
    }
    let access_token = body
        .get("access_token")
        .and_then(Value::as_str)
        .context("the issuer returned no access token")?
        .to_owned();
    let refresh_token = body
        .get("refresh_token")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| credentials.refresh_token.clone());
    Ok(Credentials {
        access_token,
        refresh_token,
        token_endpoint: credentials.token_endpoint.clone(),
        client_id: credentials.client_id.clone(),
        issuer: credentials.issuer.clone(),
        expires_at: expires_at_from(&body, SystemTime::now()),
    })
}

/// `expires_at` from a token response's `expires_in`, when present.
fn expires_at_from(body: &Value, now: SystemTime) -> Option<u64> {
    let expires_in = body.get("expires_in").and_then(Value::as_u64)?;
    Some(system_unix_secs(now).saturating_add(expires_in))
}

/// A process-wide lock on `~/.config/daimyoctl/credentials.lock`.
///
/// Dropping the guard unlocks. A crash releases the lock because the kernel
/// drops the file descriptor.
fn credentials_lock(dir: Option<&std::path::Path>) -> Result<CredentialLock> {
    let path = config_dir(dir)?.join("credentials.lock");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).context("the config directory could not be created")?;
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .context("the credentials lock could not be opened")?;
    lock_exclusive(&file)?;
    Ok(CredentialLock { file })
}

/// Holds an exclusive lock on the credentials file.
struct CredentialLock {
    file: std::fs::File,
}

impl Drop for CredentialLock {
    fn drop(&mut self) {
        let _ = unlock(&self.file);
    }
}

/// Takes an exclusive lock, blocking until another process releases it.
fn lock_exclusive(file: &std::fs::File) -> Result<()> {
    #[cfg(unix)]
    {
        // SAFETY: `flock` only locks `file`'s descriptor.
        let result = unsafe { libc_flock(file, LOCK_EX) };
        if result != 0 {
            return Err(std::io::Error::last_os_error())
                .context("the credentials lock could not be taken");
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}

/// Releases the lock taken by [`lock_exclusive`].
fn unlock(file: &std::fs::File) -> Result<()> {
    #[cfg(unix)]
    {
        // SAFETY: `flock` only unlocks `file`'s descriptor.
        let result = unsafe { libc_flock(file, LOCK_UN) };
        if result != 0 {
            return Err(std::io::Error::last_os_error())
                .context("the credentials lock could not be released");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = file;
    }
    Ok(())
}

#[cfg(unix)]
const LOCK_EX: i32 = 2;
#[cfg(unix)]
const LOCK_UN: i32 = 8;

/// `flock(2)` without a libc crate: one syscall, no extra dependency.
///
/// # Safety
///
/// `file` must stay open for the call. `operation` is `LOCK_EX` or `LOCK_UN`.
/// The syscall only locks or unlocks that descriptor; it does not dereference
/// caller memory.
#[cfg(unix)]
unsafe fn libc_flock(file: &std::fs::File, operation: i32) -> i32 {
    use std::os::unix::io::AsRawFd;
    // SAFETY: the signature matches flock(2) on this platform.
    unsafe extern "C" {
        fn flock(fd: i32, operation: i32) -> i32;
    }
    // SAFETY: `as_raw_fd` is valid while `file` is borrowed, and `operation`
    // is one of the two constants above.
    unsafe { flock(file.as_raw_fd(), operation) }
}

/// Starts a device authorization, retrying without `offline_access` when the
/// issuer rejects that scope.
pub async fn request_device_code(
    http: &reqwest::Client,
    device_endpoint: &str,
    client_id: &str,
) -> Result<Value> {
    let with_offline = post_device(
        http,
        device_endpoint,
        client_id,
        "openid profile offline_access",
    )
    .await?;
    if device_error(&with_offline) == Some("invalid_scope") {
        return post_device(http, device_endpoint, client_id, "openid profile").await;
    }
    Ok(with_offline)
}

/// Posts one device-authorization request and returns its JSON body.
///
/// An `invalid_scope` body is returned instead of failing, so the caller can
/// retry with a smaller scope. Any other error status fails.
async fn post_device(
    http: &reqwest::Client,
    device_endpoint: &str,
    client_id: &str,
    scope: &str,
) -> Result<Value> {
    let response = http
        .post(device_endpoint)
        .form(&[("client_id", client_id), ("scope", scope)])
        .send()
        .await
        .context("the device authorization request failed")?;
    let status = response.status();
    let body: Value = response
        .json()
        .await
        .context("the device authorization response was not JSON")?;
    if status.is_success() || device_error(&body) == Some("invalid_scope") {
        return Ok(body);
    }
    let error = device_error(&body).unwrap_or("the issuer rejected the device authorization");
    bail!("the issuer rejected the device authorization: {error}");
}

/// The OAuth `error` field of a device or token response.
fn device_error(body: &Value) -> Option<&str> {
    body.get("error").and_then(Value::as_str)
}

/// Builds credentials from a successful token response.
pub fn credentials_from_token(
    body: &Value,
    issuer: &str,
    client_id: &str,
    token_endpoint: &str,
) -> Result<Credentials> {
    let access_token = body
        .get("access_token")
        .and_then(Value::as_str)
        .context("the issuer returned no access token")?
        .to_owned();
    Ok(Credentials {
        access_token,
        refresh_token: body
            .get("refresh_token")
            .and_then(Value::as_str)
            .map(str::to_owned),
        token_endpoint: token_endpoint.to_owned(),
        client_id: client_id.to_owned(),
        issuer: issuer.trim_end_matches('/').to_owned(),
        expires_at: expires_at_from(body, SystemTime::now()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(expires_at: Option<u64>, refresh: bool) -> Credentials {
        Credentials {
            access_token: "access".to_owned(),
            refresh_token: refresh.then(|| "refresh".to_owned()),
            token_endpoint: "http://issuer.test/token".to_owned(),
            client_id: "daimyo".to_owned(),
            issuer: "http://issuer.test".to_owned(),
            expires_at,
        }
    }

    #[test]
    fn near_expiry_needs_refresh_and_a_fresh_token_does_not() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        assert!(sample(Some(1_060), true).needs_refresh(now));
        assert!(sample(Some(1_000), true).needs_refresh(now));
        assert!(!sample(Some(1_061), true).needs_refresh(now));
        assert!(!sample(None, true).needs_refresh(now));
    }

    #[test]
    fn token_response_expiry_is_now_plus_expires_in() {
        let body = serde_json::json!({"expires_in": 300});
        let now = UNIX_EPOCH + Duration::from_secs(50);
        assert_eq!(expires_at_from(&body, now), Some(350));
        assert_eq!(expires_at_from(&serde_json::json!({}), now), None);
    }
}
