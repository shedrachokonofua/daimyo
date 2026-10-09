//! The per-run grants file the sidecar reads (P9, §9.1).

use std::fmt;

use serde::{Deserialize, Serialize};
use serde::{Deserializer, Serializer};

use crate::ids::RunId;

/// The contents of `/grants/grants.json` in the per-run Secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantsFile {
    /// The run these grants belong to.
    pub run: RunId,
    /// The issued grants.
    pub grants: Vec<IssuedGrant>,
}

impl GrantsFile {
    /// Builds a grants file for `run`.
    pub fn new(run: RunId, grants: Vec<IssuedGrant>) -> Self {
        Self { run, grants }
    }
}
/// A credential the sidecar proxies on behalf of the agent (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IssuedGrant {
    /// A LiteLLM virtual key, proxied on port 15001.
    Model {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the model gateway.
        upstream: url::Url,
        /// The virtual key.
        token: SecretString,
    },
    /// A run token for the Daimyo API, proxied on port 15003.
    DaimyoApi {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the Daimyo API.
        upstream: url::Url,
        /// The run token with `aud: daimyo`.
        token: SecretString,
    },
    // Git and Http variants are added in M2.
}

/// A secret string that never appears in logs or `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps a secret value.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The secret value; callers must never log or persist it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

impl Serialize for SecretString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for SecretString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ok(Self(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_string_never_prints_its_value() {
        let secret = SecretString::new("sk-super-secret");
        assert_eq!(format!("{secret:?}"), "***");
        assert_eq!(format!("{secret}"), "***");
        assert_eq!(secret.expose(), "sk-super-secret");
    }

    #[test]
    fn grants_file_round_trips_with_the_raw_secret() {
        let file = GrantsFile::new(
            RunId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            vec![IssuedGrant::DaimyoApi {
                name: "daimyo".into(),
                upstream: url::Url::parse("http://127.0.0.1:15003").unwrap(),
                token: SecretString::new("run-token"),
            }],
        );
        let json = serde_json::to_string(&file).unwrap();
        assert!(
            json.contains("run-token"),
            "the file must carry the raw secret"
        );
        assert_eq!(
            json,
            r#"{"run":"01J9Z8GYB2M3N4P5Q6R7S8T9V0","grants":[{"kind":"daimyo_api","name":"daimyo","upstream":"http://127.0.0.1:15003/","token":"run-token"}]}"#
        );
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        let debug = format!("{back:?}");
        assert!(debug.contains("***"), "Debug must mask secrets: {debug}");
        assert!(
            !debug.contains("run-token"),
            "Debug must mask secrets: {debug}"
        );
    }
}
