//! Reading secrets for grants (P4, Q1).
//!
//! [`OpenBaoKv`] reads OpenBao KV v2 (`GET /v1/<mount>/data/<path>`) with a
//! token loaded from a file; [`StaticSecrets`] serves a fixed map for dev and
//! tests. The org GitLab bot token lives at `orgs/<org>/gitlab`, key `token`.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;

use async_trait::async_trait;
use daimyo_types::grants::SecretString;
use serde::Deserialize;
use url::Url;

use crate::{BrokerError, Result};

/// Reads one key out of a secret at `path`.
#[async_trait]
pub trait SecretStore: Send + Sync {
    /// Returns the value of `key` inside the secret at `path`.
    ///
    /// A missing path or key is an error; the value must never be logged.
    async fn read(&self, path: &str, key: &str) -> Result<SecretString>;
}

/// A fixed map of secrets, keyed by `(path, key)`, for dev and tests (Q1).
#[derive(Clone, Default)]
pub struct StaticSecrets {
    values: HashMap<(String, String), String>,
}

impl StaticSecrets {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the value of `key` inside `path`.
    pub fn insert(
        mut self,
        path: impl Into<String>,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.values.insert((path.into(), key.into()), value.into());
        self
    }
}

impl fmt::Debug for StaticSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticSecrets")
            .field("entries", &self.values.len())
            .finish()
    }
}

#[async_trait]
impl SecretStore for StaticSecrets {
    async fn read(&self, path: &str, key: &str) -> Result<SecretString> {
        self.values
            .get(&(path.to_owned(), key.to_owned()))
            .map(|value| SecretString::new(value.clone()))
            .ok_or_else(|| BrokerError::Secret {
                path: path.to_owned(),
                key: key.to_owned(),
                reason: "not in the static map".into(),
            })
    }
}

/// OpenBao KV v2 client: `GET /v1/<mount>/data/<path>` (Q1).
///
/// The token is read from a file on every request, so a rotated token file
/// takes effect without restarting the broker.
pub struct OpenBaoKv {
    http: reqwest::Client,
    /// Address of the OpenBao server, e.g. `https://openbao.home.shdr.ch`.
    addr: Url,
    /// KV v2 mount name.
    mount: String,
    /// File holding the OpenBao token, one line.
    token_file: PathBuf,
}

impl OpenBaoKv {
    /// Reads `mount`'s KV v2 secrets from `addr`, authenticating with the token in `token_file`.
    pub fn new(addr: Url, mount: impl Into<String>, token_file: impl Into<PathBuf>) -> Self {
        Self {
            http: reqwest::Client::new(),
            addr,
            mount: mount.into(),
            token_file: token_file.into(),
        }
    }

    fn token(&self) -> Result<String> {
        let raw = std::fs::read_to_string(&self.token_file).map_err(|err| BrokerError::Secret {
            path: self.token_file.display().to_string(),
            key: "token".into(),
            reason: err.to_string(),
        })?;
        let token = raw.trim().to_owned();
        if token.is_empty() {
            return Err(BrokerError::Secret {
                path: self.token_file.display().to_string(),
                key: "token".into(),
                reason: "the token file is empty".into(),
            });
        }
        Ok(token)
    }
}

impl fmt::Debug for OpenBaoKv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenBaoKv")
            .field("addr", &self.addr)
            .field("mount", &self.mount)
            .field("token_file", &self.token_file)
            .finish()
    }
}

/// The KV v2 read response: `{"data": {"data": {<key>: <value>}}}`.
#[derive(Deserialize)]
struct KvResponse {
    data: KvData,
}

#[derive(Deserialize)]
struct KvData {
    data: HashMap<String, String>,
}

#[async_trait]
impl SecretStore for OpenBaoKv {
    async fn read(&self, path: &str, key: &str) -> Result<SecretString> {
        let path = path.trim_matches('/');
        let url = self
            .addr
            .join(&format!("v1/{}/data/{path}", self.mount))
            .map_err(|err| BrokerError::Secret {
                path: path.to_owned(),
                key: key.to_owned(),
                reason: err.to_string(),
            })?;
        let response = self
            .http
            .get(url)
            .header("X-Vault-Token", self.token()?)
            .send()
            .await
            .map_err(|err| BrokerError::Secret {
                path: path.to_owned(),
                key: key.to_owned(),
                reason: err.to_string(),
            })?;
        let status = response.status();
        if !status.is_success() {
            return Err(BrokerError::Secret {
                path: path.to_owned(),
                key: key.to_owned(),
                reason: format!("openbao returned {status}"),
            });
        }
        let body: KvResponse = response.json().await.map_err(|err| BrokerError::Secret {
            path: path.to_owned(),
            key: key.to_owned(),
            reason: err.to_string(),
        })?;
        body.data
            .data
            .get(key)
            .filter(|value| !value.is_empty())
            .map(|value| SecretString::new(value.clone()))
            .ok_or_else(|| BrokerError::Secret {
                path: path.to_owned(),
                key: key.to_owned(),
                reason: "the secret has no such key".into(),
            })
    }
}
