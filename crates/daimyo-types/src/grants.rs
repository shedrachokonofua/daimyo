//! The per-task grants file the sidecar reads (P9, §9.1).
//!
//! `Model` and `DaimyoApi` grants are proxied by bearer token; `Git` grants
//! inject HTTP Basic `oauth2:<token>` and are restricted to one repository;
//! `Http` grants inject the grant's credential, if any, and are restricted
//! to its declared path prefixes; `Mcp` grants inject the server's
//! credential and enforce the grant's tool allowlist and per-tool policies
//! (§9.1, §9.4).
//!
//! A file may also carry the task's [`ToolPolicies`]: the org-level entries
//! and the harness built-in groups the sidecar's policy engine enforces,
//! with the call context their CEL rules see (§9.4).

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::crd::GitAccess;
use crate::git_route::GitRestriction;
use crate::tool_files::McpFileRule;
use crate::tool_policy::{McpTool, ToolPolicies};
use crate::workload::Workload;

/// The contents of `/grants/grants.json` in the per-task Secret.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GrantsFile {
    /// The workload these grants belong to.
    pub workload: Workload,
    /// An explicit false disables the built-in question tool in pod harnesses.
    #[serde(default, rename = "askUser", skip_serializing_if = "Option::is_none")]
    pub ask_user: Option<bool>,
    /// The issued grants.
    pub grants: Vec<IssuedGrant>,
    /// Resolved child-task tools declared by the pinned revision (§11a).
    #[serde(default)]
    pub calls: Vec<GrantedCall>,
    /// Server-configured child-call budget for each parent task/turn.
    #[serde(default, rename = "agentCallLimits")]
    pub agent_call_limits: AgentCallLimits,
    /// Whether the `agents` tools offer `background: true` (a session whose
    /// revision enables background jobs). Older files read as `false`.
    #[serde(
        default,
        rename = "backgroundCalls",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub background_calls: bool,
    /// The journal sink the sidecar streams progress to (§8.7); absent for
    /// tasks and sessions that do not journal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<JournalSink>,
    /// The tool permission policies the sidecar enforces (§9.4); absent
    /// when neither the org nor the agent's harness sets any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_policies: Option<ToolPolicies>,
    /// The memory stores the sidecar syncs (§11c.3); absent for a task or
    /// session that attaches none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<crate::memory::MemorySync>,
    /// Swarm membership for sessions belonging to a runtime swarm (SPEC-0005).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<crate::swarm::SwarmGrant>,
    /// Whether this session workload may schedule durable `session_alarm` timers
    /// (true for non-external session workloads, SPEC-0005 Stage 2).
    #[serde(
        default,
        rename = "sessionAlarms",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub session_alarms: bool,
    /// Organization name the workload belongs to (used by built-in org-scoped
    /// API tools such as sandbox creation). Absent on older grants files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,
    /// SandboxClass names the workload may create sandboxes from (WS-9).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sandboxes: Vec<String>,
    /// Data stores attached to the workload, its swarm or its workflow when
    /// the grants were minted. The control plane authorizes each call against
    /// the attachments held at that moment. Absent on older grants files.
    #[serde(default, rename = "dataStores", skip_serializing_if = "Vec::is_empty")]
    pub data_stores: Vec<DataStoreGrant>,
    /// True when the engine explicitly fenced this workload's grants (revocation).
    ///
    /// Absent/`false` on ordinary startup and credential renewals so the sidecar
    /// preserves startup listeners unless grants were explicitly revoked.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub revoked: bool,
    /// Digest of the effective `GrantSpec` list installed into the live pod
    /// for gateway-enabled sessions, so supervisor reloads detect turn-scoped
    /// grants and restore session grants on the next full-scope turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_grant_digest: Option<String>,
}

impl GrantsFile {
    /// Builds a grants file for `workload`, with no policy block.
    pub fn new(workload: Workload, grants: Vec<IssuedGrant>) -> Self {
        Self {
            workload,
            ask_user: None,
            grants,
            calls: Vec::new(),
            agent_call_limits: AgentCallLimits::default(),
            background_calls: false,
            journal: None,
            tool_policies: None,
            memory: None,
            swarm: None,
            session_alarms: false,
            org: None,
            sandboxes: Vec::new(),
            data_stores: Vec::new(),
            revoked: false,
            effective_grant_digest: None,
        }
    }

    /// Builds an explicitly revoked (empty) grants file that instructs the
    /// sidecar to drop routes on every listener and refuse new writes.
    pub fn revoked(workload: Workload) -> Self {
        let mut file = Self::new(workload, Vec::new());
        file.revoked = true;
        file
    }

    /// The restrictions the Git write grants set.
    pub fn git_restrictions(&self) -> std::collections::BTreeSet<GitRestriction> {
        self.grants
            .iter()
            .flat_map(IssuedGrant::git_restrictions)
            .collect()
    }

    /// Whether this grants file carries any ref-scoped Git write grant that
    /// requires a sidecar advertising `scoped-git-writes` (§8.6, 1.5).
    pub fn has_scoped_git_write(&self) -> bool {
        self.grants.iter().any(IssuedGrant::is_scoped_git_write)
    }

    /// Returns a copy of this grants file with every scoped Git write grant
    /// omitted so an unverified/legacy sidecar never receives scoped Git
    /// credentials at pod startup (§8.6, 1.5).
    pub fn without_scoped_git_writes(&self) -> Self {
        let mut copy = self.clone();
        copy.grants.retain(|g| !g.is_scoped_git_write());
        copy
    }

    /// Sets the organization name for this workload.
    pub fn with_org(mut self, org: impl Into<String>) -> Self {
        self.org = Some(org.into());
        self
    }

    /// Sets the SandboxClass names permitted for this workload (WS-9).
    pub fn with_sandboxes(mut self, sandboxes: Vec<String>) -> Self {
        self.sandboxes = sandboxes;
        self
    }

    /// Sets the swarm membership context for swarm member workloads (SPEC-0005).
    pub fn with_swarm(mut self, swarm: crate::swarm::SwarmGrant) -> Self {
        self.swarm = Some(swarm);
        self
    }

    /// Sets the memory stores the sidecar syncs (§11c.3).
    pub fn with_memory(mut self, memory: crate::memory::MemorySync) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Sets the journal sink (§8.7).
    pub fn with_journal(mut self, journal: JournalSink) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Attaches the tool permission policies the sidecar enforces (§9.4).
    pub fn with_tool_policies(mut self, policies: ToolPolicies) -> Self {
        self.tool_policies = Some(policies);
        self
    }
}

/// One data store a workload may use through the built-in store tools.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataStoreGrant {
    /// The store's name.
    pub name: String,
    /// `state` or `doc`.
    pub kind: String,
    /// Whether the attachment allows writes.
    #[serde(default)]
    pub write: bool,
}

/// Per-parent-turn limits enforced by the built-in agents MCP server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentCallLimits {
    /// Maximum simultaneously running calls; zero disables calls.
    pub concurrent: u32,
    /// Maximum admitted calls, including failures, in one turn.
    pub total: u32,
}

impl Default for AgentCallLimits {
    fn default() -> Self {
        Self {
            concurrent: 4,
            total: 16,
        }
    }
}

/// A declared call resolved to the target endpoint's operation at mint time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantedCall {
    /// Declared `<agent>.<operation>` call.
    pub call: String,
    /// Organization the target belongs to.
    pub org: String,
    /// Target agent's project for scoped task creation.
    pub project: String,
    /// Target agent name.
    pub agent: String,
    /// Target operation name.
    pub operation: String,
    /// Target agent's description.
    pub description: String,
    /// Resolved input schema, including harness defaults.
    pub input_schema: serde_json::Value,
    /// Target operation's deadline, formatted as a duration.
    pub deadline: String,
}

/// Where and how the sidecar journals a running task's or session's progress
/// (§8.7).
///
/// The engine writes this into the grants Secret. The sidecar streams the
/// agent's events and the workspace's changed files to the org bucket under
/// `prefix` as they happen; on a resumed pod the replay guard refuses a
/// re-run of each tool call the crash left open unless it is known to be safe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalSink {
    /// Upstream S3 endpoint, path-style.
    pub endpoint: url::Url,
    /// Signing region.
    pub region: String,
    /// The org bucket.
    pub bucket: String,
    /// Journal prefix, ending in `/`, e.g.
    /// `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/journal/`.
    pub prefix: String,
    /// Access key id of the server-held credential.
    pub access_key_id: String,
    /// Secret access key of the server-held credential.
    pub secret_access_key: SecretString,
    /// Longest time between incremental syncs, in seconds (default 5, §8.7).
    pub interval_secs: u64,
    /// The sequence number the next journaled event gets: 1 on a first
    /// launch, the journal's committed sequence + 1 on a resume (§8.7).
    pub start_sequence: u64,
    /// The tool calls a crash left open, which the replay guard enforces on
    /// this pod (§8.7), each answered at most once; empty on a first launch.
    /// A single object, as written before the list, is read as one call.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "crate::contract::one_or_many"
    )]
    pub resume_guard: Vec<crate::contract::InterruptedToolCall>,
    /// When true, only event segments (`events-*.jsonl`) are flushed to S3 and
    /// `/workspace` is NOT scanned or archived into tar.zst journal objects
    /// (used when `/workspace` lives on a durable block PVC with CSI snapshots).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub event_only: bool,
}

/// Existing grant Secret used as a Kubernetes TokenRequest lifetime bound.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretBinding {
    /// Kubernetes Secret name in the task namespace.
    pub name: String,
    /// UID of that exact Secret, preventing a same-name replacement from reusing tokens.
    pub uid: String,
}

/// A credential the sidecar proxies on behalf of the agent (§9.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IssuedGrant {
    /// A model credential, proxied on port 15001.
    Model {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the model gateway.
        upstream: url::Url,
        /// The virtual key or gateway task token.
        token: SecretString,
        /// Optional ordered fallback aliases per requested model alias; tried
        /// transparently by the sidecar model proxy on retryable upstream errors.
        #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
        fallbacks: std::collections::BTreeMap<String, Vec<String>>,
        /// Whether the upstream is a model gateway that owns retries, failover,
        /// cooldowns and replay. Molecule and the sidecar make one request per
        /// logical model call and surface its typed error unchanged.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        gateway: bool,
        /// Effective model allowlist enforced by the sidecar for gateway grants.
        /// Empty on LiteLLM grants so existing serialized files stay unchanged.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        models: Vec<String>,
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
        /// Optional write ref allowlist enforced on `git-receive-pack` (decision 137).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refs: Option<Vec<String>>,
        /// Optional required old commit SHA for single-ref compare-and-update pushes.
        #[serde(
            default,
            rename = "expectedOldSha",
            skip_serializing_if = "Option::is_none"
        )]
        expected_old_sha: Option<String>,
        /// Require fast-forward updates on the scoped ref.
        #[serde(
            default,
            rename = "fastForwardOnly",
            skip_serializing_if = "std::ops::Not::not"
        )]
        fast_forward_only: bool,
        /// Whether Git push options (`push-options` capability on
        /// `git-receive-pack`) are allowed. Defaults to allowed when omitted.
        #[serde(
            default,
            rename = "allowPushOptions",
            skip_serializing_if = "Option::is_none"
        )]
        allow_push_options: Option<bool>,
    },
    /// An HTTP API credential, proxied on port 15004.
    Http {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream base URL of the grant.
        upstream: url::Url,
        /// Allowed path prefixes, percent-encoded.
        path_prefixes: Vec<String>,
        /// The header the sidecar injects; `None` for an upstream without
        /// client auth. Flattened, so the file keeps `header`/`token` at
        /// the grant level.
        #[serde(flatten)]
        credential: Option<GrantCredential>,
        /// Whether the grant only carries file rules (§9.6): the sidecar's
        /// http port does not serve it. Older files read as `false`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        internal: bool,
    },
    /// An MCP server credential, proxied on port 15006 (§9.1).
    Mcp {
        /// Grant name from the agent spec; the sidecar serves `/<name>/mcp`.
        name: String,
        /// Upstream Streamable HTTP URL of the MCP server.
        upstream: url::Url,
        /// The header the sidecar injects; `None` for a server without
        /// client auth. Flattened, so the file keeps `header`/`token` at
        /// the grant level.
        #[serde(flatten)]
        credential: Option<GrantCredential>,
        /// The grant's tool entries (§9.1, §9.4): the allowlist and each
        /// tool's policy. `None` forwards every tool, each under the
        /// §9.4 default policy.
        tools: Option<Vec<McpTool>>,
        /// The grant's file rules (§9.6); older files read as none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        files: Option<Vec<McpFileRule>>,
    },
    /// The org bucket, proxied on port 15007 (section 9.1).
    ///
    /// The prefixes are concrete: the broker resolved `<self>` and `<owner>`
    /// at mint time. `credential` is the server-held key the sidecar re-signs
    /// with; it never reaches the agent.
    S3 {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream S3 endpoint, path-style.
        endpoint: url::Url,
        /// The org bucket every request must name.
        bucket: String,
        /// Signing region.
        region: String,
        /// Concrete prefixes and the access each allows.
        prefixes: Vec<crate::crd::S3Prefix>,
        /// Access key id of the server-held credential.
        access_key_id: String,
        /// Secret access key of the server-held credential.
        secret_access_key: SecretString,
    },
    /// A Secret-bound Kubernetes API credential, proxied on port 15009.
    Kubernetes {
        /// Grant name from the agent spec.
        name: String,
        /// Cluster API server URL.
        upstream: url::Url,
        /// PEM certificate authority used to verify the API server.
        ca_pem: String,
        /// Secret-bound ServiceAccount token; never enters the agent container.
        token: SecretString,
    },
    /// A tunnel grant: the sidecar's outbound client holds the token (§9.5).
    Tunnel {
        /// Grant name from the agent spec.
        name: String,
        /// Upstream WebSocket URL of the tunnel server.
        upstream: url::Url,
        /// Task token sent as Bearer authorization.
        token: SecretString,
        /// Optional allowlist of loopback ports the tunnel may reach.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ports: Option<Vec<u16>>,
    },
}

/// The header an `http` or `mcp` grant's sidecar route sends upstream
/// (§9.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantCredential {
    /// Name of the header the credential is sent in.
    pub header: String,
    /// The credential value, with the configured prefix applied.
    pub token: SecretString,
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

impl IssuedGrant {
    /// The restrictions this grant sets on a Git write; empty for every other
    /// grant.
    pub fn git_restrictions(&self) -> std::collections::BTreeSet<GitRestriction> {
        let Self::Git {
            access: GitAccess::Write,
            refs,
            expected_old_sha,
            fast_forward_only,
            allow_push_options,
            ..
        } = self
        else {
            return Default::default();
        };
        [
            (refs.is_some(), GitRestriction::Refs),
            (expected_old_sha.is_some(), GitRestriction::ExpectedOldSha),
            (*fast_forward_only, GitRestriction::FastForwardOnly),
            (
                *allow_push_options == Some(false),
                GitRestriction::PushOptions,
            ),
        ]
        .into_iter()
        .filter_map(|(set, restriction)| set.then_some(restriction))
        .collect()
    }

    /// Whether this grant is a scoped Git write grant requiring proxy-side
    /// `git-receive-pack` validation (`scoped-git-writes`, §8.6, 1.5).
    pub fn is_scoped_git_write(&self) -> bool {
        !self.git_restrictions().is_empty()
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
    use crate::ids::TaskId;
    fn task_workload() -> Workload {
        Workload::Task(TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap())
    }

    #[test]
    fn kubernetes_grant_round_trips_and_masks_token() {
        let grant = IssuedGrant::Kubernetes {
            name: "cluster".into(),
            upstream: url::Url::parse("https://kubernetes.default.svc").unwrap(),
            ca_pem: "cluster-ca".into(),
            token: SecretString::new("bound-pod-token"),
        };
        let json = serde_json::to_string(&grant).unwrap();
        assert!(json.contains("bound-pod-token"));
        assert!(json.contains("cluster-ca"));
        assert_eq!(serde_json::from_str::<IssuedGrant>(&json).unwrap(), grant);
        assert!(!format!("{grant:?}").contains("bound-pod-token"));
    }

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
            task_workload(),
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
            r#"{"workload":{"kind":"task","id":"01J9Z8GYB2M3N4P5Q6R7S8T9V0"},"grants":[{"kind":"daimyo_api","name":"daimyo","upstream":"http://127.0.0.1:15003/","token":"task-token"}],"calls":[],"agentCallLimits":{"concurrent":4,"total":16}}"#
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
    fn tunnel_grant_round_trips_and_masks_token() {
        let file = GrantsFile::new(
            task_workload(),
            vec![IssuedGrant::Tunnel {
                name: "browser-tunnel".into(),
                upstream: url::Url::parse("wss://desktop.home.shdr.ch/api/tunnel").unwrap(),
                token: SecretString::new("jwt.bearer.token"),
                ports: Some(vec![5173]),
            }],
        );
        let json = serde_json::to_string(&file).unwrap();
        assert!(json.contains("jwt.bearer.token"));
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        let debug = format!("{back:?}");
        assert!(debug.contains("***"));
        assert!(!debug.contains("jwt.bearer.token"));
    }

    #[test]
    fn git_and_http_grants_round_trip_and_mask_secrets() {
        let file = GrantsFile::new(
            task_workload(),
            vec![
                IssuedGrant::Git {
                    name: "plan-artifacts".into(),
                    upstream: url::Url::parse("https://gitlab.home.shdr.ch").unwrap(),
                    repo: "seven30/plan-artifacts".into(),
                    access: GitAccess::Write,
                    token: SecretString::new("glpat-secret"),
                    refs: Some(vec!["refs/heads/cicada/action-1".into()]),
                    expected_old_sha: None,
                    fast_forward_only: false,
                    allow_push_options: Some(false),
                },
                IssuedGrant::Http {
                    name: "gitlab-issues".into(),
                    upstream: url::Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
                    path_prefixes: vec!["/projects/seven30%2Fbrink/issues".into()],
                    credential: Some(GrantCredential {
                        header: "PRIVATE-TOKEN".into(),
                        token: SecretString::new("glpat-issues"),
                    }),
                    internal: false,
                },
            ],
        );
        let json = serde_json::to_string(&file).unwrap();
        assert!(json.contains("\"allowPushOptions\":false"), "{json}");
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        assert!(back.has_scoped_git_write());
        assert_eq!(back.without_scoped_git_writes().grants.len(), 1);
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
                credential,
                ..
            } => {
                assert_eq!(path_prefixes, &["/projects/seven30%2Fbrink/issues"]);
                let credential = credential.as_ref().expect("an http credential");
                assert_eq!(credential.header, "PRIVATE-TOKEN");
                assert_eq!(credential.token.expose(), "glpat-issues");
            }
            other => panic!("expected an http grant, got {other:?}"),
        }
    }

    #[test]
    fn http_grant_without_auth_carries_no_credential() {
        let file = GrantsFile::new(
            task_workload(),
            vec![IssuedGrant::Http {
                name: "pagerduty".into(),
                upstream: url::Url::parse("https://api.pagerduty.com").unwrap(),
                path_prefixes: vec!["/incidents".into()],
                credential: None,
                internal: false,
            }],
        );
        let json = serde_json::to_value(&file).unwrap();
        let grant = &json["grants"][0];
        assert!(
            grant.get("header").is_none() && grant.get("token").is_none(),
            "{grant}"
        );
        let back: GrantsFile = serde_json::from_value(json).unwrap();
        assert_eq!(back, file);
    }

    #[test]
    fn mcp_grant_round_trips_and_masks_secrets() {
        let file = GrantsFile::new(
            task_workload(),
            vec![IssuedGrant::Mcp {
                name: "web".into(),
                upstream: url::Url::parse("http://web-mcp.example.svc:8000/mcp").unwrap(),
                credential: Some(GrantCredential {
                    header: "Authorization".into(),
                    token: SecretString::new("Bearer web-mcp-secret"),
                }),
                tools: Some(vec!["browser_open".into(), "browser_scrape".into()]),
                files: None,
            }],
        );
        let json = serde_json::to_string(&file).unwrap();
        let back: GrantsFile = serde_json::from_str(&json).unwrap();
        assert_eq!(back, file);
        assert!(
            json.contains("web-mcp-secret"),
            "the file must carry the raw secret"
        );
        let debug = format!("{file:?}");
        assert!(
            !debug.contains("web-mcp-secret"),
            "Debug must mask: {debug}"
        );
        match &back.grants[0] {
            IssuedGrant::Mcp {
                name,
                upstream,
                credential,
                tools,
                ..
            } => {
                assert_eq!(name, "web");
                assert_eq!(upstream.as_str(), "http://web-mcp.example.svc:8000/mcp");
                assert_eq!(
                    credential
                        .as_ref()
                        .map(|credential| credential.header.as_str()),
                    Some("Authorization")
                );
                assert_eq!(
                    tools.as_deref(),
                    Some(
                        [
                            McpTool::Plain("browser_open".to_owned()),
                            McpTool::Plain("browser_scrape".to_owned())
                        ]
                        .as_slice()
                    )
                );
            }
            other => panic!("expected an mcp grant, got {other:?}"),
        }
    }

    #[test]
    fn mcp_grant_without_auth_carries_no_credential() {
        let file = GrantsFile::new(
            task_workload(),
            vec![IssuedGrant::Mcp {
                name: "web".into(),
                upstream: url::Url::parse("http://web-mcp.example.svc:8000/mcp").unwrap(),
                credential: None,
                tools: Some(vec!["scrape".into(), "search_web".into()]),
                files: None,
            }],
        );
        let json = serde_json::to_value(&file).unwrap();
        let grant = &json["grants"][0];
        assert!(
            grant.get("header").is_none() && grant.get("token").is_none(),
            "{grant}"
        );
        let back: GrantsFile = serde_json::from_value(json).unwrap();
        assert_eq!(back, file);

        // A file written before auth became optional still parses with its credential.
        let legacy = r#"{"workload":{"kind":"task","id":"01J9Z8GYB2M3N4P5Q6R7S8T9V0"},"grants":[{"kind":"mcp","name":"d","upstream":"http://d/mcp","header":"Authorization","token":"Bearer t","tools":null}]}"#;
        let legacy: GrantsFile = serde_json::from_str(legacy).unwrap();
        let IssuedGrant::Mcp { credential, .. } = &legacy.grants[0] else {
            panic!("expected an mcp grant");
        };
        assert_eq!(credential.as_ref().unwrap().token.expose(), "Bearer t");
    }

    #[test]
    fn file_rules_and_internal_grants_round_trip_and_default_to_none() {
        // A file written before file rules existed still parses: no rules,
        // and every http grant served.
        let legacy = r#"{"workload":{"kind":"task","id":"01J9Z8GYB2M3N4P5Q6R7S8T9V0"},"grants":[
            {"kind":"mcp","name":"nextcloud","upstream":"http://gw/mcp","tools":["read"]},
            {"kind":"http","name":"files","upstream":"http://nc","path_prefixes":["/dav/"],"header":"Authorization","token":"Basic t"}]}"#;
        let mut file: GrantsFile = serde_json::from_str(legacy).unwrap();
        match (&file.grants[0], &file.grants[1]) {
            (
                IssuedGrant::Mcp { files, .. },
                IssuedGrant::Http {
                    internal,
                    credential,
                    ..
                },
            ) => {
                assert_eq!(*files, None);
                assert!(!*internal);
                assert_eq!(credential.as_ref().unwrap().token.expose(), "Basic t");
            }
            other => panic!("expected an mcp and an http grant, got {other:?}"),
        }
        // Neither field is written when unset, so an older sidecar reads
        // what a newer broker writes for an agent without file rules.
        let unset = serde_json::to_value(&file).unwrap();
        assert!(unset["grants"][0].get("files").is_none(), "{unset}");
        assert!(unset["grants"][1].get("internal").is_none(), "{unset}");

        let rule: McpFileRule = serde_json::from_value(serde_json::json!({
            "tool": "read", "download": {"via": "files", "path": "/dav/{path}"},
        }))
        .unwrap();
        if let IssuedGrant::Mcp { files, .. } = &mut file.grants[0] {
            *files = Some(vec![rule.clone()]);
        }
        if let IssuedGrant::Http { internal, .. } = &mut file.grants[1] {
            *internal = true;
        }
        let json = serde_json::to_value(&file).unwrap();
        assert_eq!(json["grants"][0]["files"][0]["download"]["via"], "files");
        assert_eq!(json["grants"][1]["internal"], true);
        assert_eq!(json["grants"][1]["token"], "Basic t");
        let back: GrantsFile = serde_json::from_value(json).unwrap();
        assert_eq!(back, file);
    }

    #[test]
    fn resolved_calls_round_trip_with_camel_case_schema_and_default_empty() {
        let mut file = GrantsFile::new(task_workload(), vec![]);
        let mut legacy = serde_json::to_value(&file).unwrap();
        legacy.as_object_mut().unwrap().remove("calls");
        assert!(
            serde_json::from_value::<GrantsFile>(legacy)
                .unwrap()
                .calls
                .is_empty()
        );
        file.calls.push(GrantedCall {
            call: "trip-planner.ask".into(),
            org: "seven30".into(),
            project: "marrow".into(),
            agent: "trip-planner".into(),
            operation: "ask".into(),
            description: "Plan a trip".into(),
            input_schema: serde_json::json!({"type": "object"}),
            deadline: "2h".into(),
        });
        let json = serde_json::to_value(&file).unwrap();
        assert_eq!(
            json["calls"][0]["inputSchema"],
            serde_json::json!({"type": "object"})
        );
        assert_eq!(serde_json::from_value::<GrantsFile>(json).unwrap(), file);
    }

    #[test]
    fn agent_call_limits_default_and_round_trip_in_grants() {
        let legacy = serde_json::json!({"workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"}, "grants": []});
        let mut file: GrantsFile = serde_json::from_value(legacy).unwrap();
        assert_eq!(file.agent_call_limits.concurrent, 4);
        assert_eq!(file.agent_call_limits.total, 16);
        file.agent_call_limits.concurrent = 2;
        file.agent_call_limits.total = 7;
        let value = serde_json::to_value(&file).unwrap();
        assert_eq!(
            value["agentCallLimits"],
            serde_json::json!({"concurrent": 2, "total": 7})
        );
        assert_eq!(serde_json::from_value::<GrantsFile>(value).unwrap(), file);
    }

    #[test]
    fn sandboxes_omit_when_empty_and_round_trip_when_set() {
        let empty = GrantsFile::new(task_workload(), vec![]);
        let json = serde_json::to_value(&empty).unwrap();
        assert!(json.get("sandboxes").is_none());
        assert!(
            serde_json::from_value::<GrantsFile>(json)
                .unwrap()
                .sandboxes
                .is_empty()
        );

        let with = empty.with_sandboxes(vec!["linux-dev".to_owned(), "gpu".to_owned()]);
        let json = serde_json::to_value(&with).unwrap();
        assert_eq!(json["sandboxes"], serde_json::json!(["linux-dev", "gpu"]));
        assert_eq!(serde_json::from_value::<GrantsFile>(json).unwrap(), with);
    }
}
