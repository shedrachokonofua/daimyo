//! The per-task grants file the sidecar reads (P9, §9.1).
//!
//! `Model` and `DaimyoApi` grants are proxied by bearer token; `Git` grants
//! inject HTTP Basic `oauth2:<token>` and are restricted to one repository;
//! `Http` grants inject the grant's own header and are restricted to its
//! declared path prefixes; `Mcp` grants inject the server's credential and
//! enforce the grant's tool allowlist (§9.1).

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::crd::GitAccess;
use crate::ids::TaskId;

/// The contents of `/grants/grants.json` in the per-task Secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantsFile {
    /// The task these grants belong to.
    pub task: TaskId,
    /// The issued grants.
    pub grants: Vec<IssuedGrant>,
}

impl GrantsFile {
    /// Builds a grants file for `task`.
    pub fn new(task: TaskId, grants: Vec<IssuedGrant>) -> Self {
        Self { task, grants }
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
    /// A task token for the Daimyo API, proxied on port 15003.
    DaimyoApi {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the Daimyo API.
        upstream: url::Url,
        /// The task token with `aud: daimyo`.
        token: SecretString,
    },
    /// A Git repository credential, proxied on port 15002.
    Git {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the org's Git host.
        upstream: url::Url,
        /// `<group>/<project>` repository the grant may reach.
        repo: String,
        /// Whether the grant may push.
        access: GitAccess,
        /// The org's Git bot token.
        token: SecretString,
    },
    /// A header-injecting credential, proxied on port 15004.
    Http {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the grant.
        upstream: url::Url,
        /// Allowed path prefixes, percent-encoded.
        path_prefixes: Vec<String>,
        /// Name of the header the credential is sent in.
        header: String,
        /// The secret value.
        token: SecretString,
    },
    /// An MCP server credential, proxied on port 15006 (§9.1).
    Mcp {
        /// Grant name from the agent spec; the sidecar serves `/<name>/mcp`.
        name: String,
        /// Upstream Streamable HTTP URL of the MCP server.
        upstream: url::Url,
        /// Name of the header the credential is sent in.
        header: String,
        /// The credential value, with the configured prefix applied.
        token: SecretString,
        /// The tool allowlist; `None` forwards every tool.
        tools: Option<Vec<String>>,
    },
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
            TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            vec![IssuedGrant::DaimyoApi {
                name: "daimyo".into(),
                upstream: url::Url::parse("http://127.0.0.1:15003").unwrap(),
                token: SecretString::new("task-token"),
            }],
        );
        let json = serde_json::to_string(&file).unwrap();
        assert!(
            json.contains("task-token"),
            "the file must carry the raw secret"
        );
        assert_eq!(
            json,
            r#"{"task":"01J9Z8GYB2M3N4P5Q6R7S8T9V0","grants":[{"kind":"daimyo_api","name":"daimyo","upstream":"http://127.0.0.1:15003/","token":"task-token"}]}"#
        );
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        let debug = format!("{back:?}");
        assert!(debug.contains("***"), "Debug must mask secrets: {debug}");
        assert!(
            !debug.contains("task-token"),
            "Debug must mask secrets: {debug}"
        );
    }

    #[test]
    fn git_and_http_grants_round_trip_and_mask_secrets() {
        let file = GrantsFile::new(
            TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            vec![
                IssuedGrant::Git {
                    name: "plan-artifacts".into(),
                    upstream: url::Url::parse("https://gitlab.home.shdr.ch").unwrap(),
                    repo: "seven30/plan-artifacts".into(),
                    access: GitAccess::Write,
                    token: SecretString::new("glpat-secret"),
                },
                IssuedGrant::Http {
                    name: "gitlab-issues".into(),
                    upstream: url::Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
                    path_prefixes: vec!["/projects/seven30%2Fbrink/issues".into()],
                    header: "PRIVATE-TOKEN".into(),
                    token: SecretString::new("glpat-issues"),
                },
            ],
        );
        let json = serde_json::to_string(&file).unwrap();
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        let debug = format!("{file:?}");
        assert!(!debug.contains("glpat-secret"), "Debug must mask: {debug}");
        assert!(!debug.contains("glpat-issues"), "Debug must mask: {debug}");
        match &back.grants[0] {
            IssuedGrant::Git { repo, access, .. } => {
                assert_eq!(repo, "seven30/plan-artifacts");
                assert_eq!(*access, GitAccess::Write);
            }
            other => panic!("expected a git grant, got {other:?}"),
        }
        match &back.grants[1] {
            IssuedGrant::Http {
                path_prefixes,
                header,
                ..
            } => {
                assert_eq!(path_prefixes, &["/projects/seven30%2Fbrink/issues"]);
                assert_eq!(header, "PRIVATE-TOKEN");
            }
            other => panic!("expected an http grant, got {other:?}"),
        }
    }

    #[test]
    fn mcp_grant_round_trips_and_masks_secrets() {
        let file = GrantsFile::new(
            TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            vec![IssuedGrant::Mcp {
                name: "deskplane".into(),
                upstream: url::Url::parse("http://deskplane-mcp.deskplane.svc:8100/mcp").unwrap(),
                header: "Authorization".into(),
                token: SecretString::new("Bearer deskplane-secret"),
                tools: Some(vec!["browser_open".into(), "browser_scrape".into()]),
            }],
        );
        let json = serde_json::to_string(&file).unwrap();
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        assert!(
            json.contains("deskplane-secret"),
            "the file must carry the raw secret"
        );
        let debug = format!("{file:?}");
        assert!(
            !debug.contains("deskplane-secret"),
            "Debug must mask: {debug}"
        );
        match &back.grants[0] {
            IssuedGrant::Mcp {
                name,
                upstream,
                header,
                tools,
                ..
            } => {
                assert_eq!(name, "deskplane");
                assert_eq!(
                    upstream.as_str(),
                    "http://deskplane-mcp.deskplane.svc:8100/mcp"
                );
                assert_eq!(header, "Authorization");
                assert_eq!(
                    tools.as_deref(),
                    Some(["browser_open".to_owned(), "browser_scrape".to_owned()].as_slice())
                );
            }
            other => panic!("expected an mcp grant, got {other:?}"),
        }
    }
}
