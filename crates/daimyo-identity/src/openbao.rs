//! The OpenBao client the Transit signer and the KV secrets reader share (§18.3).
//!
//! [`OpenBao`] owns the server's OpenBao credential. Two auth methods exist:
//!
//! - **Kubernetes** (preferred): the server logs in at
//!   `v1/auth/<mount>/login` with its projected ServiceAccount token, renews
//!   the client token at ~2/3 of its lease and logs in again when renewal
//!   fails or the lease hits its max TTL. No standing credential lives in the
//!   cluster.
//! - **Token file**: a token read from a file on every request, so a rotated
//!   file takes effect without a restart. Periodic tokens are renewed
//!   (`auth/token/renew-self`) at ~half their TTL.
//!
//! Error responses surface as `openbao returned <status>: <messages>`, never
//! as a body decode failure.
//!
//! Each `get`, `post`, `token`, and maintenance pass has a 10-second
//! end-to-end deadline, including credential reads, session-lock waits,
//! authentication, and response bodies. A timed-out maintenance pass logs
//! the failure and retries on a subsequent pass.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;

use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Maximum duration of one public operation, including authentication.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the maintenance task wakes when no renewal is due: re-reads a
/// token file and retries a failed lookup or login.
const POLL_INTERVAL: Duration = Duration::from_secs(30);

/// Delay before retrying a failed renewal or login while the current token is
/// still valid.
const RETRY_INTERVAL: Duration = Duration::from_secs(10);

/// How the server authenticates to OpenBao (§18.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpenBaoAuthMethod {
    /// A token read from this file on every request.
    TokenFile(PathBuf),
    /// Kubernetes auth: log in to `v1/auth/<mount>/login` as `role` with the
    /// ServiceAccount JWT in `jwt_file`.
    Kubernetes {
        /// The Kubernetes auth backend's mount path, e.g. `kubernetes`.
        mount: String,
        /// The backend role bound to the server's ServiceAccount.
        role: String,
        /// The projected ServiceAccount token, re-read at every login.
        jwt_file: PathBuf,
    },
}

/// Why an OpenBao request failed. Never carries token material.
#[derive(Debug, thiserror::Error)]
pub enum OpenBaoError {
    /// OpenBao answered with a non-success status; `message` joins its `errors`.
    #[error("openbao returned {status}: {message}")]
    Status {
        /// The HTTP status code.
        status: u16,
        /// OpenBao's error messages, joined with `; `.
        message: String,
    },
    /// The request could not be sent or its body not received.
    #[error("openbao request failed: {0}")]
    Transport(String),
    /// The entire operation exceeded its deadline.
    #[error("openbao operation timed out")]
    Timeout,
    /// A success response whose body is not what the caller expected.
    #[error("openbao response is not usable: {0}")]
    Body(String),
    /// The token or JWT file could not be read.
    #[error("openbao credential {path}: {reason}")]
    Credential {
        /// The file.
        path: String,
        /// Why it is unusable.
        reason: String,
    },
}

/// An OpenBao address plus the credential every request is sent with.
///
/// Cheap to clone; clones share one credential, so the signer and the secrets
/// reader log in and renew once.
#[derive(Clone)]
pub struct OpenBao {
    inner: Arc<Inner>,
}

struct Inner {
    http: reqwest::Client,
    address: url::Url,
    method: OpenBaoAuthMethod,
    session: Mutex<Option<Session>>,
}

/// The token in use and what OpenBao said about its lifetime.
struct Session {
    token: SecretString,
    /// `None` when the token never expires, or its TTL is not known yet.
    lease: Option<Lease>,
    /// Token file mode: whether `lookup-self` has reported the TTL.
    looked_up: bool,
}

struct Lease {
    duration: Duration,
    renewable: bool,
    renew_at: Instant,
    expires_at: Instant,
}

impl Lease {
    /// A lease of `secs` seconds starting now, renewed after `fraction` of it;
    /// `None` for a token that does not expire.
    fn starting_now(secs: u64, renewable: bool, fraction: (u32, u32)) -> Option<Self> {
        if secs == 0 {
            return None;
        }
        let now = Instant::now();
        let duration = Duration::from_secs(secs);
        Some(Self {
            duration,
            renewable,
            renew_at: now + duration * fraction.0 / fraction.1,
            expires_at: now + duration,
        })
    }

    /// Pushes the next attempt out by [`RETRY_INTERVAL`], but never past expiry.
    fn retry_later(&mut self) {
        let now = Instant::now();
        let remaining = self.expires_at.saturating_duration_since(now);
        self.renew_at = now + RETRY_INTERVAL.min(remaining / 2);
    }
}

/// Kubernetes leases are renewed at 2/3 of their duration.
const KUBERNETES_RENEW: (u32, u32) = (2, 3);
/// Token-file leases are renewed at half their TTL.
const TOKEN_FILE_RENEW: (u32, u32) = (1, 2);

impl OpenBao {
    /// A client for `address` authenticating with `method`. Nothing is sent
    /// until the first request or [`OpenBao::maintain`].
    pub fn new(http: reqwest::Client, address: url::Url, method: OpenBaoAuthMethod) -> Self {
        Self {
            inner: Arc::new(Inner {
                http,
                address,
                method,
                session: Mutex::new(None),
            }),
        }
    }

    /// The OpenBao address.
    pub fn address(&self) -> &url::Url {
        &self.inner.address
    }

    /// The auth method.
    pub fn method(&self) -> &OpenBaoAuthMethod {
        &self.inner.method
    }

    /// `GET <address>/<path>` with the current token; the JSON body on success.
    pub async fn get(&self, path: &str) -> Result<Value, OpenBaoError> {
        self.send(reqwest::Method::GET, path, None).await
    }

    /// `POST <address>/<path>` with `body` and the current token.
    pub async fn post(&self, path: &str, body: &Value) -> Result<Value, OpenBaoError> {
        self.send(reqwest::Method::POST, path, Some(body)).await
    }

    /// The token to send now.
    ///
    /// Token file mode re-reads the file. Kubernetes mode logs in when there
    /// is no token, and renews (or logs in again) once the lease is due.
    pub async fn token(&self) -> Result<SecretString, OpenBaoError> {
        tokio::time::timeout(OPERATION_TIMEOUT, self.token_inner())
            .await
            .map_err(|_| OpenBaoError::Timeout)?
    }

    async fn token_inner(&self) -> Result<SecretString, OpenBaoError> {
        match &self.inner.method {
            OpenBaoAuthMethod::TokenFile(path) => self.token_from_file(path).await,
            OpenBaoAuthMethod::Kubernetes {
                mount,
                role,
                jwt_file,
            } => {
                let mut session = self.inner.session.lock().await;
                if let Some(current) = session.as_ref()
                    && current
                        .lease
                        .as_ref()
                        .is_none_or(|lease| Instant::now() < lease.renew_at)
                {
                    return Ok(current.token.clone());
                }
                self.refresh_kubernetes(&mut session, mount, role, jwt_file)
                    .await
            }
        }
    }

    /// One maintenance pass: logs in (Kubernetes) or re-reads the file and
    /// learns its TTL (token file), and renews a lease that is due. Failures
    /// are logged. Returns when the next renewal is due, if any.
    pub async fn maintain(&self) -> Option<Instant> {
        match tokio::time::timeout(OPERATION_TIMEOUT, self.maintain_inner()).await {
            Ok(next) => next,
            Err(_) => {
                tracing::error!(
                    address = %self.inner.address,
                    error = %OpenBaoError::Timeout,
                    "openbao maintenance failed"
                );
                None
            }
        }
    }

    async fn maintain_inner(&self) -> Option<Instant> {
        if let Err(err) = self.token_inner().await {
            tracing::error!(address = %self.inner.address, error = %err, "openbao authentication failed");
        }
        if matches!(self.inner.method, OpenBaoAuthMethod::TokenFile(_)) {
            self.maintain_token_file().await;
        }
        let session = self.inner.session.lock().await;
        session
            .as_ref()
            .and_then(|session| session.lease.as_ref())
            .map(|lease| lease.renew_at)
    }

    /// Runs [`OpenBao::maintain`] until every clone of this client is dropped:
    /// at start, whenever a renewal is due, and at least every 30 seconds.
    pub fn spawn_maintenance(&self) -> tokio::task::JoinHandle<()> {
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let next = Self { inner }.maintain().await;
                let now = Instant::now();
                let poll = now + POLL_INTERVAL;
                let wake = next.map_or(poll, |due| due.min(poll));
                tokio::time::sleep_until(wake.max(now + Duration::from_millis(100))).await;
            }
        })
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, OpenBaoError> {
        tokio::time::timeout(OPERATION_TIMEOUT, self.send_inner(method, path, body))
            .await
            .map_err(|_| OpenBaoError::Timeout)?
    }

    async fn send_inner(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, OpenBaoError> {
        let url = self.url(path)?;
        let token = self.token_inner().await?;
        let mut request = self
            .inner
            .http
            .request(method, url)
            .header("X-Vault-Token", token.expose_secret());
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request
            .send()
            .await
            .map_err(|err| OpenBaoError::Transport(err.to_string()))?;
        read_response(response).await
    }

    fn url(&self, path: &str) -> Result<url::Url, OpenBaoError> {
        self.inner
            .address
            .join(path)
            .map_err(|err| OpenBaoError::Transport(format!("{path}: {err}")))
    }

    async fn token_from_file(&self, path: &Path) -> Result<SecretString, OpenBaoError> {
        let token = read_credential(path).await?;
        let mut session = self.inner.session.lock().await;
        match session.as_ref() {
            Some(current) if current.token.expose_secret() == token => Ok(current.token.clone()),
            previous => {
                if previous.is_some() {
                    tracing::info!(path = %path.display(), "openbao token file changed; using the new token");
                }
                let token = SecretString::from(token);
                *session = Some(Session {
                    token: token.clone(),
                    lease: None,
                    looked_up: false,
                });
                Ok(token)
            }
        }
    }

    /// Token file mode: learn the TTL once per token, renew when due.
    async fn maintain_token_file(&self) {
        let mut session = self.inner.session.lock().await;
        let Some(current) = session.as_mut() else {
            return;
        };
        if !current.looked_up {
            match self
                .with_token(
                    reqwest::Method::GET,
                    "v1/auth/token/lookup-self",
                    &current.token,
                )
                .await
            {
                Ok(body) => {
                    let ttl = body
                        .pointer("/data/ttl")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let renewable = body
                        .pointer("/data/renewable")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    current.lease = Lease::starting_now(ttl, renewable, TOKEN_FILE_RENEW);
                    current.looked_up = true;
                }
                Err(err) => {
                    tracing::warn!(error = %err, "openbao token lookup failed; the token is not renewed");
                }
            }
            return;
        }
        let Some(lease) = current.lease.as_mut() else {
            return;
        };
        if !lease.renewable || Instant::now() < lease.renew_at {
            return;
        }
        match self.renew(&current.token).await {
            Ok((secs, renewable)) => {
                current.lease = Lease::starting_now(secs, renewable, TOKEN_FILE_RENEW);
                tracing::debug!(ttl_secs = secs, "openbao token renewed");
            }
            Err(err) => {
                tracing::warn!(error = %err, "openbao token renewal failed");
                lease.retry_later();
            }
        }
    }

    /// Kubernetes mode: renew the current lease, else log in. A login failure
    /// keeps a still-valid token and retries shortly.
    async fn refresh_kubernetes(
        &self,
        session: &mut Option<Session>,
        mount: &str,
        role: &str,
        jwt_file: &Path,
    ) -> Result<SecretString, OpenBaoError> {
        let now = Instant::now();
        if let Some(current) = session.as_mut()
            && let Some(lease) = current.lease.as_ref()
            && lease.renewable
            && now < lease.expires_at
        {
            match self.renew(&current.token).await {
                Ok((secs, renewable)) if Duration::from_secs(secs) >= lease.duration => {
                    current.lease = Lease::starting_now(secs, renewable, KUBERNETES_RENEW);
                    tracing::debug!(ttl_secs = secs, "openbao token renewed");
                    return Ok(current.token.clone());
                }
                Ok(_) => {
                    tracing::info!("openbao token reached its max TTL; logging in again");
                }
                Err(err) => {
                    tracing::warn!(error = %err, "openbao token renewal failed; logging in again");
                }
            }
        }
        match self.login(mount, role, jwt_file).await {
            Ok(fresh) => {
                let token = fresh.token.clone();
                *session = Some(fresh);
                Ok(token)
            }
            Err(err) => {
                if let Some(current) = session.as_mut()
                    && let Some(lease) = current.lease.as_mut()
                    && Instant::now() < lease.expires_at
                {
                    tracing::warn!(error = %err, "openbao login failed; keeping the current token");
                    lease.retry_later();
                    return Ok(current.token.clone());
                }
                *session = None;
                Err(err)
            }
        }
    }

    async fn login(
        &self,
        mount: &str,
        role: &str,
        jwt_file: &Path,
    ) -> Result<Session, OpenBaoError> {
        let jwt = read_credential(jwt_file).await?;
        let path = format!("v1/auth/{}/login", mount.trim_matches('/'));
        let response = self
            .inner
            .http
            .post(self.url(&path)?)
            .json(&json!({ "role": role, "jwt": jwt }))
            .send()
            .await
            .map_err(|err| OpenBaoError::Transport(err.to_string()))?;
        let body = read_response(response).await?;
        let (token, secs, renewable) = auth_block(&body)?;
        let token = token.ok_or_else(|| {
            OpenBaoError::Body(format!("{path} response has no auth.client_token"))
        })?;
        tracing::info!(mount, role, ttl_secs = secs, "logged in to openbao");
        Ok(Session {
            token: SecretString::from(token),
            lease: Lease::starting_now(secs, renewable, KUBERNETES_RENEW),
            looked_up: true,
        })
    }

    /// `auth/token/renew-self`: the renewed `(lease seconds, renewable)`.
    async fn renew(&self, token: &SecretString) -> Result<(u64, bool), OpenBaoError> {
        let body = self
            .with_token(reqwest::Method::POST, "v1/auth/token/renew-self", token)
            .await?;
        let (_, secs, renewable) = auth_block(&body)?;
        Ok((secs, renewable))
    }

    async fn with_token(
        &self,
        method: reqwest::Method,
        path: &str,
        token: &SecretString,
    ) -> Result<Value, OpenBaoError> {
        let mut request = self
            .inner
            .http
            .request(method.clone(), self.url(path)?)
            .header("X-Vault-Token", token.expose_secret());
        if method == reqwest::Method::POST {
            request = request.json(&json!({}));
        }
        let response = request
            .send()
            .await
            .map_err(|err| OpenBaoError::Transport(err.to_string()))?;
        read_response(response).await
    }
}

impl std::fmt::Debug for OpenBao {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenBao")
            .field("address", &self.inner.address.as_str())
            .field("method", &self.inner.method)
            .finish_non_exhaustive()
    }
}

/// `auth.client_token`, `auth.lease_duration` and `auth.renewable`.
fn auth_block(body: &Value) -> Result<(Option<String>, u64, bool), OpenBaoError> {
    let auth = body
        .get("auth")
        .filter(|auth| auth.is_object())
        .ok_or_else(|| OpenBaoError::Body("response has no auth block".into()))?;
    Ok((
        auth.get("client_token")
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_owned),
        auth.get("lease_duration")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        auth.get("renewable")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    ))
}

/// A token or JWT file's trimmed contents; an empty file is an error.
async fn read_credential(path: &Path) -> Result<String, OpenBaoError> {
    let raw = tokio::fs::read_to_string(path)
        .await
        .map_err(|err| OpenBaoError::Credential {
            path: path.display().to_string(),
            reason: err.to_string(),
        })?;
    let value = raw.trim();
    if value.is_empty() {
        return Err(OpenBaoError::Credential {
            path: path.display().to_string(),
            reason: "the file is empty".into(),
        });
    }
    Ok(value.to_owned())
}

/// The JSON body of a success response; an error response becomes
/// [`OpenBaoError::Status`] carrying OpenBao's `errors`.
async fn read_response(response: reqwest::Response) -> Result<Value, OpenBaoError> {
    let status = response.status();
    let body = response
        .bytes()
        .await
        .map_err(|err| OpenBaoError::Transport(err.to_string()))?;
    if !status.is_success() {
        return Err(OpenBaoError::Status {
            status: status.as_u16(),
            message: error_message(&body),
        });
    }
    if body.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&body).map_err(|err| OpenBaoError::Body(err.to_string()))
}

/// OpenBao's `{"errors": [...]}` joined with `; `, else the body text.
fn error_message(body: &[u8]) -> String {
    const NONE: &str = "no error message";
    if let Ok(value) = serde_json::from_slice::<Value>(body)
        && let Some(errors) = value.get("errors").and_then(Value::as_array)
    {
        let messages: Vec<&str> = errors
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|message| !message.is_empty())
            .collect();
        return if messages.is_empty() {
            NONE.to_owned()
        } else {
            messages.join("; ")
        };
    }
    let text = String::from_utf8_lossy(body);
    let text = text.trim();
    if text.is_empty() {
        NONE.to_owned()
    } else {
        text.chars().take(200).collect()
    }
}
