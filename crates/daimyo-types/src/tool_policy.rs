//! Tool permission policies (§9.4): the decisions tools carry, the entries
//! that declare them, and the grants-file block a task's sidecar enforces.
//!
//! Every tool an agent can call through Daimyo has a policy — `allow`,
//! `deny`, `ask` or `auto` — set per tool name or glob on `mcp` grants
//! ([`McpTool`]) and on harness built-ins ([`HarnessTool`]), and per org on
//! `Org.spec.toolPolicies` ([`ToolPolicyEntry`]). The sidecar enforces MCP
//! calls itself; the harness runner points each CLI's native permission hook
//! at the sidecar's decision endpoint for built-ins, and the same engine
//! decides both (§9.4).
//!
//! This module holds the shared shapes and the pure helpers both sides use:
//! the grants-file [`ToolPolicies`] block, the resolved [`ToolDecision`] and
//! its precedence lattice, glob matching ([`glob_matches`]) and the secret
//! redaction an `ask` approval's arguments go through
//! ([`redact_arguments`]).

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::workload::WorkloadKind;

/// The default `ask` timeout in seconds (§9.4): an approval nobody resolves
/// denies after it, while the task keeps running.
pub const DEFAULT_APPROVAL_TIMEOUT_SECS: u32 = 600;

/// The largest body a tool-approval park request may carry (§9.4): the whole
/// JSON document, arguments included. A person reads the arguments to decide,
/// so megabytes of them are not an approval; file content travels by the
/// `$file` rules instead (§9.6). The API refuses a larger body with 413 and
/// the sidecar refuses to send one.
pub const TOOL_APPROVAL_BODY_LIMIT: usize = 2 * 1024 * 1024;

/// The harness built-in tool groups a policy may name (§6.3, §9.4).
pub const BUILTIN_GROUPS: [&str; 3] = ["bash", "files", "web"];

/// The decisions an `ask` approval of a tool call may resolve with (§9.4).
///
/// They are the approval's `decisions` list, so the shared approval routes
/// validate a resolution against them unchanged (§11.4).
pub const TOOL_APPROVAL_DECISIONS: [&str; 3] = ["allow_once", "allow_session", "deny"];

/// What a policy entry decides about one tool (§9.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ToolPolicy {
    /// Forward the call; every decision is still audited (§9.4).
    Allow,
    /// Refuse the call, and hide the tool from tool lists.
    Deny,
    /// Park the call on an approval until a person resolves it.
    Ask,
    /// Decide per call: the entry's CEL `when` rule yields `allow`, `deny`
    /// or `ask` for that call's arguments.
    Auto,
}

impl ToolPolicy {
    /// The wire name: `allow`, `deny`, `ask` or `auto`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Ask => "ask",
            Self::Auto => "auto",
        }
    }
}

impl std::fmt::Display for ToolPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One policy entry: a tool name or glob, its policy, and for `auto` the CEL
/// rule that decides each call (§9.4).
///
/// On an `mcp` grant `name` globs the tool names of that grant's server; on
/// `Org.spec.toolPolicies` it globs a built-in group name (`bash`, `files`,
/// `web`) or an MCP tool name (`<tool>`, or `<grant>/<tool>` to name one
/// server's tool).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolPolicyEntry {
    /// The tool name or glob this entry matches.
    pub name: String,
    /// The decision this entry carries.
    pub policy: ToolPolicy,
    /// CEL over `{tool, args, agent, task, session, principal}` producing
    /// `"allow"`, `"deny"` or `"ask"`; required for `auto`, ignored otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// Explicit read-only classification authorizing unattended probes on `mcp`
    /// grants. Discovery annotations from `tools/list` never authorize a read.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
}

/// An `mcp` grant's `tools` entry (§9.1, §9.4).
///
/// A plain string is the pre-§9.4 allowlist shorthand: that tool, allowed.
/// An object carries the tool's policy. The grant's `tools` list doubles as
/// its allowlist: a tool no entry matches is denied and hidden.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum McpTool {
    /// A tool name or glob, allowed (the §9.1 allowlist shorthand).
    Plain(String),
    /// A tool name or glob with its policy.
    Entry(ToolPolicyEntry),
}

impl McpTool {
    /// The name or glob this entry matches.
    pub fn name(&self) -> &str {
        match self {
            McpTool::Plain(name) => name,
            McpTool::Entry(entry) => &entry.name,
        }
    }

    /// This entry as a full [`ToolPolicyEntry`]; a plain name is `allow`.
    pub fn entry(&self) -> ToolPolicyEntry {
        match self {
            McpTool::Plain(name) => ToolPolicyEntry {
                name: name.clone(),
                policy: ToolPolicy::Allow,
                when: None,
                read_only: false,
            },
            McpTool::Entry(entry) => entry.clone(),
        }
    }
}

impl From<&str> for McpTool {
    fn from(name: &str) -> Self {
        McpTool::Plain(name.to_owned())
    }
}

impl From<String> for McpTool {
    fn from(name: String) -> Self {
        McpTool::Plain(name)
    }
}

impl schemars::JsonSchema for McpTool {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("McpTool")
    }

    /// A string or an object: structural only through
    /// `x-kubernetes-preserve-unknown-fields` without a `type` (as
    /// `PromptSource` does); the controller validates the shape when it
    /// compiles the revision.
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "An mcp grant's `tools` entry: a tool name or glob (allowed), or `{name, policy, when?, readOnly?}` (§9.4).",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// One event permission entry on an `mcp` grant (separate from tool permissions).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpEventPermissionEntry {
    /// Event name or glob pattern matching upstream catalog event names.
    pub name: String,
    /// `allow` or `deny` (`ask`/`auto` are refused for unattended event consumption).
    #[serde(default = "default_event_allow")]
    pub policy: ToolPolicy,
    /// Optional required argument constraints; every listed key must equal the requested value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<std::collections::BTreeMap<String, Value>>,
}

fn default_event_allow() -> ToolPolicy {
    ToolPolicy::Allow
}

/// An `mcp` grant's `events` entry. Unlike `tools`, omitting `events` grants
/// zero event permissions (fail closed).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum McpEventPermission {
    /// Plain event name or glob pattern, allowed.
    Plain(String),
    /// Structured event permission with policy and optional argument constraints.
    Entry(McpEventPermissionEntry),
}

impl McpEventPermission {
    /// Event name or glob pattern.
    pub fn name(&self) -> &str {
        match self {
            Self::Plain(name) => name,
            Self::Entry(entry) => &entry.name,
        }
    }

    /// Returns this entry normalized as [`McpEventPermissionEntry`].
    pub fn entry(&self) -> McpEventPermissionEntry {
        match self {
            Self::Plain(name) => McpEventPermissionEntry {
                name: name.clone(),
                policy: ToolPolicy::Allow,
                arguments: None,
            },
            Self::Entry(entry) => entry.clone(),
        }
    }

    /// Whether this permission matches `event` and satisfies any argument constraints.
    pub fn matches(&self, event: &str, args: &Map<String, Value>) -> bool {
        let entry = self.entry();
        if !glob_matches(&entry.name, event) {
            return false;
        }
        if let Some(required) = &entry.arguments {
            for (k, want) in required {
                if args.get(k) != Some(want) {
                    return false;
                }
            }
        }
        true
    }
}

impl schemars::JsonSchema for McpEventPermission {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("McpEventPermission")
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "An mcp grant's `events` entry: an event name or glob, or `{name, policy?, arguments?}`.",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// A harness built-in group's policy (§9.4): `{policy, when?}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessToolPolicy {
    /// The decision this group carries.
    pub policy: ToolPolicy,
    /// CEL over `{tool, args, agent, task, session, principal}` producing
    /// `"allow"`, `"deny"` or `"ask"`; required for `auto`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
}

impl HarnessToolPolicy {
    /// This policy as a [`ToolPolicyEntry`] named `group`.
    pub fn entry(&self, group: &str) -> ToolPolicyEntry {
        ToolPolicyEntry {
            name: group.to_owned(),
            policy: self.policy,
            when: self.when.clone(),
            read_only: false,
        }
    }
}

/// One harness built-in group's setting (§6.3, §9.4).
///
/// `false` leaves the group off; `true` enables it allowed (the pre-§9.4
/// shorthand); an object enables it with a policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HarnessTool {
    /// The group is off (`false`, the default) or on and allowed (`true`).
    Toggle(bool),
    /// The group is on with this policy.
    Policy(HarnessToolPolicy),
}

impl Default for HarnessTool {
    fn default() -> Self {
        HarnessTool::Toggle(false)
    }
}

impl HarnessTool {
    /// Whether the group is enabled: `true`, or any policy object.
    pub fn enabled(&self) -> bool {
        match self {
            HarnessTool::Toggle(enabled) => *enabled,
            HarnessTool::Policy(policy) => policy.policy != ToolPolicy::Deny,
        }
    }

    /// The group's policy when it sets one; `None` for the `true` shorthand.
    pub fn policy(&self) -> Option<&HarnessToolPolicy> {
        match self {
            HarnessTool::Toggle(_) => None,
            HarnessTool::Policy(policy) => Some(policy),
        }
    }
}

impl schemars::JsonSchema for HarnessTool {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("HarnessTool")
    }

    /// A boolean or an object; structural only, as [`McpTool`].
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A harness built-in group: `false` (off), `true` (on, allowed), or `{policy, when?}` (§9.4).",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// The tool permission policies of one task's sidecar (§9.4).
///
/// The broker writes this block into the grants file when the org sets
/// `toolPolicies` or the agent's harness enables a group with a policy; an
/// image agent with no org policies has no block, and its sidecar enforces
/// the per-grant `mcp` entries only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolPolicies {
    /// Org-level entries from `Org.spec.toolPolicies`, in declaration order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub org: Vec<ToolPolicyEntry>,
    /// The enabled harness built-in groups with their policies, one entry
    /// per group.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub harness: Vec<ToolPolicyEntry>,
    /// Seconds an `ask` approval stays open before it denies (§9.4); the
    /// server's `[toolPolicies] approvalTimeoutSecs`, never past the task's
    /// deadline.
    #[serde(default = "default_approval_timeout_secs")]
    pub approval_timeout_secs: u32,
    /// The call context the CEL `when` rules see.
    pub context: ToolPolicyContext,
}

/// The seconds an `ask` approval stays open when the config sets none.
fn default_approval_timeout_secs() -> u32 {
    DEFAULT_APPROVAL_TIMEOUT_SECS
}

/// The workload context of one sidecar's policy decisions (§9.4): what CEL
/// `when` rules see beyond the call itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolPolicyContext {
    /// Organization of the workload.
    pub org: String,
    /// Project of the agent.
    pub project: String,
    /// Agent running the workload.
    pub agent: String,
    /// The workload's id: the task id, or the session id of a session pod.
    pub id: String,
    /// Whether `id` names a task or a session.
    pub workload_kind: WorkloadKind,
    /// The session a turn belongs to, for session tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

impl ToolPolicyContext {
    /// The `sub` of the workload these policies belong to (§7.1): CEL rules
    /// see it as `principal`.
    pub fn principal(&self) -> String {
        format!(
            "{}:{}/{}/{}/{}",
            self.workload_kind, self.org, self.project, self.agent, self.id
        )
    }
}

/// The decision one policy level reached for one call (§9.4).
///
/// `auto` entries resolve to one of these through their CEL rule before the
/// levels combine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolDecision {
    /// Forward the call.
    Allow,
    /// Refuse the call.
    Deny,
    /// Park the call on an approval.
    Ask,
}

impl ToolDecision {
    /// The wire name: `allow`, `deny` or `ask`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Ask => "ask",
        }
    }

    /// How restrictive this decision is: `deny` > `ask` > `allow`.
    pub fn restrictiveness(self) -> u8 {
        match self {
            Self::Allow => 0,
            Self::Ask => 1,
            Self::Deny => 2,
        }
    }

    /// The more restrictive of two decisions (§9.4 precedence): an org
    /// `deny` beats an agent `allow`, and an org `ask` beats an agent
    /// `allow`.
    pub fn combine(self, other: Self) -> Self {
        if self.restrictiveness() >= other.restrictiveness() {
            self
        } else {
            other
        }
    }
}

impl std::fmt::Display for ToolDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Whether `value` matches `pattern`: `*` matches any run of characters and
/// `?` any single one, as the issuer `requiredClaims` globs do (§7.1).
pub fn glob_matches(pattern: &str, value: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let value: Vec<char> = value.chars().collect();
    // Iterative wildcard matching with one backtrack point (the last `*`).
    let (mut p, mut v) = (0usize, 0usize);
    let (mut star, mut resume) = (usize::MAX, 0usize);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == value[v]) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = p;
            resume = v;
            p += 1;
        } else if star != usize::MAX {
            p = star + 1;
            resume += 1;
            v = resume;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

/// Argument-key fragments whose values are secrets and never reach an
/// approval or an audit record (§9.4: "arguments (secrets redacted)").
const SECRET_KEY_PARTS: [&str; 11] = [
    "password",
    "passwd",
    "secret",
    "token",
    "apikey",
    "api_key",
    "authorization",
    "credential",
    "private_key",
    "access_key",
    "auth",
];

/// The most characters of one argument string that survive redaction.
const MAX_STRING_CHARS: usize = 256;

/// The most items of one argument array that survive redaction.
const MAX_ARRAY_ITEMS: usize = 32;

/// The most nesting levels of one argument value that survive redaction.
const MAX_DEPTH: usize = 8;

/// The most bytes the redacted arguments of one approval carry.
const MAX_ARGUMENT_BYTES: usize = 16 * 1024;

/// What `redact_arguments` replaced a secret-looking value with.
pub const REDACTED: &str = "<redacted>";

/// `args` with secret-looking values redacted and oversized parts truncated,
/// for the approval and audit record of a tool call (§9.4).
///
/// A key whose name contains a [`SECRET_KEY_PARTS`] fragment has its value
/// replaced; long strings, long arrays and deep nesting are cut so one
/// approval row stays small.
pub fn redact_arguments(args: &Value) -> Value {
    let redacted = redact(args, 0);
    let bytes = serde_json::to_string(&redacted)
        .map(|text| text.len())
        .unwrap_or(0);
    if bytes > MAX_ARGUMENT_BYTES {
        return serde_json::json!({ "truncated": true, "bytes": bytes });
    }
    redacted
}

/// Redacts one value at `depth`.
fn redact(value: &Value, depth: usize) -> Value {
    if depth > MAX_DEPTH {
        return Value::String("<truncated>".to_owned());
    }
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| {
                    let lowered = key.to_ascii_lowercase();
                    let redacted = if SECRET_KEY_PARTS.iter().any(|part| lowered.contains(part)) {
                        Value::String(REDACTED.to_owned())
                    } else {
                        redact(value, depth + 1)
                    };
                    (key.clone(), redacted)
                })
                .collect::<Map<String, Value>>(),
        ),
        Value::Array(items) => {
            let mut kept: Vec<Value> = items
                .iter()
                .take(MAX_ARRAY_ITEMS)
                .map(|item| redact(item, depth + 1))
                .collect();
            if items.len() > MAX_ARRAY_ITEMS {
                kept.push(serde_json::json!({
                    "truncated": items.len() - MAX_ARRAY_ITEMS
                }));
            }
            Value::Array(kept)
        }
        Value::String(text) => {
            if text.chars().count() > MAX_STRING_CHARS {
                let cut: String = text.chars().take(MAX_STRING_CHARS).collect();
                Value::String(format!("{cut}…"))
            } else {
                Value::String(text.clone())
            }
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn mcp_tools_parse_both_shapes() {
        let tools: Vec<McpTool> = serde_json::from_value(json!([
            "search",
            { "name": "desktop_*", "policy": "ask" },
            { "name": "desktop_screenshot", "policy": "auto",
              "when": "args.count > 3 ? \"ask\" : \"allow\"" },
        ]))
        .unwrap();
        assert_eq!(tools[0].name(), "search");
        assert_eq!(tools[0].entry().policy, ToolPolicy::Allow);
        assert_eq!(tools[0].entry().when, None);
        assert_eq!(tools[1].entry().policy, ToolPolicy::Ask);
        assert_eq!(
            tools[2].entry().when.as_deref(),
            Some("args.count > 3 ? \"ask\" : \"allow\"")
        );
        // The shorthand round-trips as a plain string.
        assert_eq!(serde_json::to_value(&tools[0]).unwrap(), json!("search"));
        assert_eq!(
            serde_json::to_value(&tools[1]).unwrap(),
            json!({ "name": "desktop_*", "policy": "ask" })
        );
    }

    #[test]
    fn harness_tools_parse_toggles_and_policies() {
        let tools: Map<String, Value> = serde_json::from_value(json!({
            "bash": { "policy": "auto", "when": "args.command.startsWith(\"rm\") ? \"ask\" : \"allow\"" },
            "files": true,
            "web": false,
        }))
        .unwrap();
        let bash: HarnessTool = serde_json::from_value(tools["bash"].clone()).unwrap();
        let files: HarnessTool = serde_json::from_value(tools["files"].clone()).unwrap();
        let web: HarnessTool = serde_json::from_value(tools["web"].clone()).unwrap();
        let absent = HarnessTool::default();
        assert!(bash.enabled() && !web.enabled());
        assert_eq!(bash.policy().unwrap().policy, ToolPolicy::Auto);
        assert_eq!(files, HarnessTool::Toggle(true));
        assert!(files.enabled() && files.policy().is_none());
        assert!(!web.enabled() && !absent.enabled());
        let deny: HarnessTool = serde_json::from_value(json!({ "policy": "deny" })).unwrap();
        assert!(!deny.enabled(), "a denied group is off");
    }

    #[test]
    fn decisions_combine_on_the_more_restrictive() {
        use ToolDecision::{Allow, Ask, Deny};
        assert_eq!(Deny.combine(Allow), Deny);
        assert_eq!(Allow.combine(Deny), Deny);
        assert_eq!(Ask.combine(Allow), Ask);
        assert_eq!(Allow.combine(Ask), Ask);
        assert_eq!(Deny.combine(Ask), Deny);
        assert_eq!(Allow.combine(Allow), Allow);
        assert!(Deny.restrictiveness() > Ask.restrictiveness());
        assert!(Ask.restrictiveness() > Allow.restrictiveness());
    }

    #[test]
    fn globs_match_names_and_prefixes() {
        assert!(glob_matches("search", "search"));
        assert!(!glob_matches("search", "search_web"));
        assert!(glob_matches("browser_*", "browser_open"));
        assert!(glob_matches("browser_*", "browser_"));
        assert!(!glob_matches("browser_*", "desktop_open"));
        assert!(glob_matches("*", "anything"));
        assert!(glob_matches("desk?lane", "deskplane"));
        assert!(!glob_matches("desk?lane", "deskplanes"));
        assert!(glob_matches("*delete*", "desktop_delete_file"));
        assert!(glob_matches("a*b*c", "aXXbYYc"));
        assert!(!glob_matches("a*b*c", "aXXbYY"));
    }

    #[test]
    fn the_context_principal_carries_the_workload_kind() {
        let context = ToolPolicyContext {
            org: "qa".into(),
            project: "e2e".into(),
            agent: "researcher".into(),
            id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".into(),
            workload_kind: WorkloadKind::Task,
            session: None,
        };
        assert_eq!(
            context.principal(),
            "task:qa/e2e/researcher/01J9Z8GYB2M3N4P5Q6R7S8T9V0"
        );
        let context = ToolPolicyContext {
            workload_kind: WorkloadKind::Session,
            ..context
        };
        assert_eq!(
            context.principal(),
            "session:qa/e2e/researcher/01J9Z8GYB2M3N4P5Q6R7S8T9V0"
        );
    }

    #[test]
    fn the_policies_block_defaults_its_timeout() {
        let block: ToolPolicies = serde_json::from_value(json!({
            "context": { "org": "qa", "project": "e2e", "agent": "a", "id": "01J9Z8GYB2M3N4P5Q6R7S8T9V0", "workloadKind": "task" }
        }))
        .unwrap();
        assert_eq!(block.approval_timeout_secs, DEFAULT_APPROVAL_TIMEOUT_SECS);
        assert!(block.org.is_empty() && block.harness.is_empty());
        let rendered = serde_json::to_value(&block).unwrap();
        assert!(
            rendered.get("org").is_none() && rendered.get("harness").is_none(),
            "empty policy lists stay absent"
        );
    }

    #[test]
    fn secrets_are_redacted_and_oversized_parts_cut() {
        let args = json!({
            "command": "curl https://example.invalid",
            "authorization": "Bearer super-secret",
            "nested": { "api_key": "abc", "note": "kept" },
            "TOKEN": "case-insensitive",
            "long": "x".repeat(1000),
            "many": (0..100).collect::<Vec<_>>(),
        });
        let redacted = redact_arguments(&args);
        assert_eq!(redacted["authorization"], REDACTED);
        assert_eq!(redacted["nested"]["api_key"], REDACTED);
        assert_eq!(redacted["nested"]["note"], "kept");
        assert_eq!(redacted["TOKEN"], REDACTED);
        assert_eq!(redacted["command"], "curl https://example.invalid");
        assert!(
            redacted["long"].as_str().unwrap().ends_with('…'),
            "long strings are cut"
        );
        let many = redacted["many"].as_array().unwrap();
        assert_eq!(many.len(), MAX_ARRAY_ITEMS + 1);
        assert_eq!(many[MAX_ARRAY_ITEMS]["truncated"], 100 - MAX_ARRAY_ITEMS);
    }

    #[test]
    fn oversized_arguments_are_dropped_for_their_size() {
        // Keys are not capped, so enough of them outgrows the size cap even
        // though every value stays under the string cap.
        let mut map = serde_json::Map::new();
        for index in 0..200 {
            map.insert(format!("key{index}"), json!("y".repeat(200)));
        }
        let huge = Value::Object(map);
        let redacted = redact_arguments(&huge);
        assert_eq!(redacted["truncated"], true);
        assert!(redacted["bytes"].as_u64().unwrap() > MAX_ARGUMENT_BYTES as u64);
    }

    #[test]
    fn deep_nesting_stops_at_the_depth_cap() {
        let mut deep = json!("leaf");
        for _ in 0..(MAX_DEPTH + 3) {
            deep = json!({ "next": deep });
        }
        let redacted = redact_arguments(&deep);
        let mut cursor = &redacted;
        let mut levels = 0;
        while let Some(next) = cursor.get("next") {
            cursor = next;
            levels += 1;
        }
        assert!(
            levels <= MAX_DEPTH + 1,
            "{levels} levels survived (the cap is {MAX_DEPTH})"
        );
        assert_eq!(cursor, "<truncated>");
    }
}
