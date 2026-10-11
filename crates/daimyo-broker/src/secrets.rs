//! Reading secrets for grants (P4, Q1).
//!
//! [`OpenBaoKv`] reads OpenBao KV v2 (`GET /v1/<mount>/data/<path>`) through
//! the shared [`OpenBao`] client; [`StaticSecrets`] serves a fixed map for dev
//! and tests. The org GitLab bot token lives at `orgs/<org>/gitlab`, key `token`.

use std::collections::HashMap;
use std::fmt;

use async_trait::async_trait;
use daimyo_identity::OpenBao;
use daimyo_types::grants::SecretString;
use serde_json::Value;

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
/// Authentication is the shared [`OpenBao`] client's: Kubernetes auth, or a
/// token file re-read on every request so a rotated token takes effect
/// without restarting the server (§18.3).
pub struct OpenBaoKv {
    bao: OpenBao,
    /// KV v2 mount name.
    mount: String,
}

impl OpenBaoKv {
    /// Reads `mount`'s KV v2 secrets through `bao`.
    pub fn new(bao: OpenBao, mount: impl Into<String>) -> Self {
        Self {
            bao,
            mount: mount.into(),
        }
    }
}

impl fmt::Debug for OpenBaoKv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenBaoKv")
            .field("bao", &self.bao)
            .field("mount", &self.mount)
            .finish()
    }
}

#[async_trait]
impl SecretStore for OpenBaoKv {
    async fn read(&self, path: &str, key: &str) -> Result<SecretString> {
        let path = path.trim_matches('/');
        let failed = |reason: String| BrokerError::Secret {
            path: path.to_owned(),
            key: key.to_owned(),
            reason,
        };
        // The KV v2 read response: `{"data": {"data": {<key>: <value>}}}`.
        let body = self
            .bao
            .get(&format!("v1/{}/data/{path}", self.mount))
            .await
            .map_err(|err| failed(err.to_string()))?;
        let data = body
            .pointer("/data/data")
            .and_then(Value::as_object)
            .ok_or_else(|| failed("the response has no data.data object".into()))?;
        token(data, key).map_err(|reason| failed(reason.into()))
    }
}

/// The value under `key` in a KV v2 `data` object. An absent key and an empty
/// value are different failures, and each names its own.
fn token(data: &serde_json::Map<String, Value>, key: &str) -> Result<SecretString, &'static str> {
    match data.get(key) {
        None => Err("the secret has no such key"),
        Some(Value::String(value)) if value.is_empty() => Err("the secret's key token is empty"),
        Some(Value::String(value)) => Ok(SecretString::new(value.clone())),
        Some(_) => Err("the secret's key token is not a string"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_token_is_not_a_missing_key() {
        let body = serde_json::json!({"gitlab": "", "other": "x"});
        let data = body.as_object().expect("an object");
        assert_eq!(
            token(data, "gitlab").unwrap_err(),
            "the secret's key token is empty"
        );
        assert_eq!(
            token(data, "absent").unwrap_err(),
            "the secret has no such key"
        );
        assert_eq!(token(data, "other").expect("a token").expose(), "x");
    }
}
