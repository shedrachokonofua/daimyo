//! The tool permission policy engine (§9.4).
//!
//! One engine per grants file decides every tool call the sidecar sees: the
//! MCP `tools/call`s the grant routes forward, and the harness built-in
//! calls the CLIs' permission hooks ask the decision endpoint about. The
//! decision is the more restrictive of the org-level and agent-level entries
//! that match the tool — `deny` beats `ask` beats `allow` — so an org floor
//! an agent cannot widen; an `auto` entry evaluates its CEL `when` rule over
//! `{tool, args, agent, task, session, principal}` first, and a rule that
//! errors or answers anything but `allow`/`ask` denies.
//!
//! Defaults when no entry matches: MCP tools `ask`, harness built-ins
//! `allow`. A grant's allowlist is enforced before this engine (an unlisted
//! tool never reaches a decision), so the engine only sees tools the grant
//! forwards.
//!
//! The engine is rebuilt when the grants file changes ([`PolicyWatch`]),
//! alongside the [`crate::approval::ApprovalApi`] the `ask` path parks calls
//! through.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_expr::{Expr, Scope};
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::tool_policy::{
    McpTool, ToolDecision, ToolPolicy, ToolPolicyContext, ToolPolicyEntry, glob_matches,
};
use serde_json::{Value, json};

use crate::approval::ApprovalApi;
use crate::grants::GrantsWatch;

/// One policy entry with its CEL rule compiled.
struct CompiledEntry {
    /// The tool name or glob the entry matches.
    name: String,
    /// The decision the entry carries.
    policy: ToolPolicy,
    /// The compiled `when` rule of an `auto` entry.
    when: Option<Expr>,
}

/// Compiles entries, logging (and dropping the rule of) a `when` that does
/// not compile: the controller rejects those revisions, so a rule that fails
/// here is a stale grants file, and the entry denies instead of deciding
/// per call.
fn compile(entries: impl Iterator<Item = ToolPolicyEntry>) -> Vec<CompiledEntry> {
    entries
        .map(|entry| {
            let when = entry
                .when
                .as_deref()
                .map(|source| match Expr::compile(source) {
                    Ok(expr) => Some(expr),
                    Err(err) => {
                        tracing::warn!(
                            tool = %entry.name,
                            error = %err,
                            "a tool policy `when` rule does not compile; the entry denies"
                        );
                        None
                    }
                });
            CompiledEntry {
                name: entry.name,
                policy: entry.policy,
                // An `auto` entry whose rule is missing or broken has no
                // per-call decision; `decide` fails it closed.
                when: when.flatten().or_else(|| {
                    (entry.policy == ToolPolicy::Auto)
                        .then(|| Expr::compile("false").expect("a constant compiles"))
                }),
            }
        })
        .collect()
}

/// One call's decision and the entry that made it, as the audit record names
/// it (§9.4): `<level>:<entry>=<policy>`, or `default` when no entry matched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GateDecision {
    /// What the call may do.
    pub decision: ToolDecision,
    /// The audit label of the deciding entry.
    pub policy: String,
}

impl GateDecision {
    /// A decision no entry made: the level's default.
    fn default(decision: ToolDecision, what: &str) -> Self {
        Self {
            decision,
            policy: format!("default:{what}"),
        }
    }
}

/// The tool permission policies of one grants file (§9.4).
pub struct PolicyGate {
    /// Org-level entries, in declaration order.
    org: Vec<CompiledEntry>,
    /// The harness built-in groups' entries.
    harness: Vec<CompiledEntry>,
    /// The per-grant MCP tool entries, by grant name.
    mcp: BTreeMap<String, Vec<CompiledEntry>>,
    /// The call context CEL rules see.
    context: ToolPolicyContext,
    /// How long an `ask` approval stays open (§9.4).
    approval_timeout: Duration,
}

impl PolicyGate {
    /// Builds the gate from `grants`; `None` when the file carries no policy
    /// block, and the sidecar enforces the per-grant allowlists only.
    pub fn from_grants(grants: &GrantsFile) -> Option<Arc<Self>> {
        let policies = grants.tool_policies.as_ref()?;
        let mut mcp = BTreeMap::new();
        for grant in &grants.grants {
            if let IssuedGrant::Mcp {
                name,
                tools: Some(tools),
                ..
            } = grant
            {
                mcp.insert(name.clone(), compile(tools.iter().map(McpTool::entry)));
            }
        }
        Some(Arc::new(Self {
            org: compile(policies.org.iter().cloned()),
            harness: compile(policies.harness.iter().cloned()),
            mcp,
            context: policies.context.clone(),
            approval_timeout: Duration::from_secs(u64::from(policies.approval_timeout_secs)),
        }))
    }

    /// The call context CEL rules see.
    pub fn context(&self) -> &ToolPolicyContext {
        &self.context
    }

    /// How long an `ask` approval stays open before it denies (§9.4).
    pub fn approval_timeout(&self) -> Duration {
        self.approval_timeout
    }

    /// Decides one MCP tool call on grant `server` (§9.4). The grant's
    /// allowlist already passed: an unlisted tool never reaches a decision.
    pub fn decide_mcp(&self, server: &str, tool: &str, args: &Value) -> GateDecision {
        let agent = self.decide_level(
            self.mcp.get(server).map(Vec::as_slice).unwrap_or(&[]),
            "agent",
            &[tool],
            tool,
            args,
        );
        let org = self.decide_level(
            &self.org,
            "org",
            &[tool, &format!("{server}/{tool}")],
            tool,
            args,
        );
        // A grant without an allowlist forwards every tool, and a tool no
        // entry names asks (§9.4).
        combine(
            agent,
            org,
            GateDecision::default(ToolDecision::Ask, "mcp-ask"),
        )
    }

    /// Decides one harness built-in call of group `tool` (§9.4): `bash`,
    /// `files` or `web`. A group no entry names is allowed.
    pub fn decide_builtin(&self, tool: &str, args: &Value) -> GateDecision {
        let agent = self.decide_level(&self.harness, "agent", &[tool], tool, args);
        let org = self.decide_level(&self.org, "org", &[tool], tool, args);
        combine(
            agent,
            org,
            GateDecision::default(ToolDecision::Allow, "builtin-allow"),
        )
    }

    /// Whether a tool is hidden from `tools/list` (§9.4): a static `deny` at
    /// either level hides it. An `auto` entry stays visible — its rule
    /// decides per call, and a list carries no arguments.
    pub fn hides_mcp(&self, server: &str, tool: &str) -> bool {
        let identities = [tool, &format!("{server}/{tool}")];
        let denied = |entries: &[CompiledEntry], names: &[&str]| {
            entries
                .iter()
                .find(|entry| names.iter().any(|name| glob_matches(&entry.name, name)))
                .is_some_and(|entry| entry.policy == ToolPolicy::Deny)
        };
        denied(
            self.mcp.get(server).map(Vec::as_slice).unwrap_or(&[]),
            &[tool],
        ) || denied(&self.org, &identities)
    }

    /// The first entry of `entries` matching any of `names`, decided. CEL
    /// `auto` rules see `args`; every other policy decides statically.
    fn decide_level(
        &self,
        entries: &[CompiledEntry],
        level: &str,
        names: &[&str],
        tool: &str,
        args: &Value,
    ) -> Option<GateDecision> {
        let entry = entries
            .iter()
            .find(|entry| names.iter().any(|name| glob_matches(&entry.name, name)))?;
        let decision = match entry.policy {
            ToolPolicy::Allow => ToolDecision::Allow,
            ToolPolicy::Deny => ToolDecision::Deny,
            ToolPolicy::Ask => ToolDecision::Ask,
            ToolPolicy::Auto => match &entry.when {
                Some(expr) => eval_when(expr, tool, args, &self.context),
                // `compile` gives a broken `auto` rule a constant `false`,
                // which denies; this arm keeps the match exhaustive.
                None => ToolDecision::Deny,
            },
        };
        Some(GateDecision {
            decision,
            policy: format!("{level}:{}={}", entry.name, entry.policy),
        })
    }
}

/// The more restrictive of the two levels' decisions (§9.4): an org `deny`
/// beats an agent `allow`, and an org `ask` beats an agent `allow`. On equal
/// restrictiveness the agent's own entry wins: it is the more specific
/// declaration, and the org floor only binds when it is stricter.
fn combine(
    agent: Option<GateDecision>,
    org: Option<GateDecision>,
    default: GateDecision,
) -> GateDecision {
    match (agent, org) {
        (Some(agent), Some(org)) => {
            if org.decision.restrictiveness() > agent.decision.restrictiveness() {
                org
            } else {
                agent
            }
        }
        (Some(agent), None) => agent,
        (None, Some(org)) => org,
        (None, None) => default,
    }
}

/// Evaluates an `auto` entry's CEL rule (§9.4). Anything but a `"allow"` or
/// `"ask"` answer — an error, a wrong type, an unknown word — denies.
fn eval_when(expr: &Expr, tool: &str, args: &Value, context: &ToolPolicyContext) -> ToolDecision {
    let mut scope = Scope::new();
    scope.add("tool", json!(tool));
    scope.add("args", args.clone());
    scope.add("agent", json!(context.agent));
    scope.add("task", json!(context.id));
    scope.add("session", json!(context.session.as_deref().unwrap_or("")));
    scope.add("principal", json!(context.principal()));
    match expr.eval(&scope, "tool policy when") {
        Ok(value) => match value.as_str() {
            Some("allow") => ToolDecision::Allow,
            Some("ask") => ToolDecision::Ask,
            Some("deny") => ToolDecision::Deny,
            _ => {
                tracing::warn!(tool, answer = %value, "a tool policy `when` rule answered neither allow, deny nor ask; denying");
                ToolDecision::Deny
            }
        },
        Err(err) => {
            tracing::warn!(tool, error = %err, "a tool policy `when` rule failed; denying");
            ToolDecision::Deny
        }
    }
}

/// The policy state of one grants file: the engine and the API client the
/// `ask` path parks calls through.
pub struct PolicyState {
    /// The policy engine.
    pub gate: Arc<PolicyGate>,
    /// The Daimyo API the sidecar parks, polls and audits through; `None`
    /// when the grants file has no API grant (conformance), which fails
    /// every `ask` closed.
    pub api: Option<Arc<ApprovalApi>>,
}

/// The [`PolicyState`] of the grants currently on disk, rebuilt when the
/// grants file changes (X5): a renewal that carries new policies takes
/// effect on the next call, and CEL rules are compiled once per file, not
/// once per request.
pub struct PolicyWatch {
    state: Mutex<Cached>,
}

struct Cached {
    generation: u64,
    state: Option<Arc<PolicyState>>,
}

impl PolicyWatch {
    /// Watches `grants`, building the state the file carries now.
    pub fn new(grants: &GrantsFile) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Cached {
                generation: 0,
                state: PolicyState::from_grants(grants),
            }),
        })
    }

    /// The state of the grants on disk now, rebuilt when they changed.
    pub fn current(&self, grants: &GrantsWatch) -> Option<Arc<PolicyState>> {
        let file = grants.current();
        let generation = grants.generation();
        let mut cached = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cached.generation != generation {
            cached.state = PolicyState::from_grants(&file);
            cached.generation = generation;
        }
        cached.state.clone()
    }
}

impl PolicyState {
    /// The state `grants` carries, or `None` without a policy block.
    pub fn from_grants(grants: &GrantsFile) -> Option<Arc<Self>> {
        let gate = PolicyGate::from_grants(grants)?;
        Some(Arc::new(Self {
            gate,
            api: ApprovalApi::from_grants(grants).map(Arc::new),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::grants::SecretString;
    use daimyo_types::ids::TaskId;
    use daimyo_types::tool_policy::{ToolPolicies, ToolPolicyEntry};

    fn entry(name: &str, policy: ToolPolicy) -> ToolPolicyEntry {
        ToolPolicyEntry {
            name: name.to_owned(),
            policy,
            when: None,
            read_only: false,
        }
    }

    fn auto(name: &str, when: &str) -> ToolPolicyEntry {
        ToolPolicyEntry {
            name: name.to_owned(),
            policy: ToolPolicy::Auto,
            when: Some(when.to_owned()),
            read_only: false,
        }
    }

    fn grants(policies: ToolPolicies, mcp_tools: Option<Vec<McpTool>>) -> GrantsFile {
        let mut grants = vec![IssuedGrant::DaimyoApi {
            name: "daimyo".into(),
            upstream: url::Url::parse("http://127.0.0.1:15003").unwrap(),
            token: SecretString::new("task-token"),
        }];
        if let Some(tools) = mcp_tools {
            grants.push(IssuedGrant::Mcp {
                name: "deskplane".into(),
                upstream: url::Url::parse("http://deskplane.svc:8100/mcp").unwrap(),
                credential: None,
                tools: Some(tools),
                files: None,
            });
        }
        GrantsFile {
            ask_user: None,
            agent_call_limits: Default::default(),
            background_calls: false,
            workload: daimyo_types::workload::Workload::Task(
                TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            ),
            grants,
            tool_policies: Some(policies),
            journal: None,
            memory: None,
            calls: vec![],
            swarm: None,
            session_alarms: false,
            org: None,
            sandboxes: Vec::new(),
            data_stores: Vec::new(),
            revoked: false,
            effective_grant_digest: None,
        }
    }

    fn context() -> ToolPolicyContext {
        ToolPolicyContext {
            org: "qa".into(),
            project: "e2e".into(),
            agent: "researcher".into(),
            id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".into(),
            workload_kind: daimyo_types::workload::WorkloadKind::Task,
            session: Some("01JSESSION0000000000000000".into()),
        }
    }

    fn policies(org: Vec<ToolPolicyEntry>, harness: Vec<ToolPolicyEntry>) -> ToolPolicies {
        ToolPolicies {
            org,
            harness,
            approval_timeout_secs: 600,
            context: context(),
        }
    }

    #[test]
    fn a_file_without_policies_has_no_gate() {
        let file = GrantsFile::new(
            daimyo_types::workload::Workload::Task(
                TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            ),
            Vec::new(),
        );
        assert!(PolicyGate::from_grants(&file).is_none());
    }

    #[test]
    fn mcp_tools_default_to_ask_and_builtins_to_allow() {
        let gate = PolicyGate::from_grants(&grants(policies(Vec::new(), Vec::new()), None))
            .expect("a gate");
        let decision = gate.decide_mcp("deskplane", "desktop_open", &json!({}));
        assert_eq!(decision.decision, ToolDecision::Ask);
        assert_eq!(decision.policy, "default:mcp-ask");
        let decision = gate.decide_builtin("bash", &json!({}));
        assert_eq!(decision.decision, ToolDecision::Allow);
        assert_eq!(decision.policy, "default:builtin-allow");
    }

    #[test]
    fn agent_entries_decide_their_tools() {
        let gate = PolicyGate::from_grants(&grants(
            policies(Vec::new(), Vec::new()),
            Some(vec![
                McpTool::Plain("desktop_screenshot".into()),
                // A specific entry must come before the glob that would
                // also match it: the first match in declaration order wins.
                McpTool::Entry(entry("desktop_delete", ToolPolicy::Deny)),
                McpTool::Entry(entry("desktop_*", ToolPolicy::Ask)),
            ]),
        ))
        .expect("a gate");
        // The first matching entry wins, in declaration order.
        assert_eq!(
            gate.decide_mcp("deskplane", "desktop_screenshot", &json!({}))
                .decision,
            ToolDecision::Allow
        );
        assert_eq!(
            gate.decide_mcp("deskplane", "desktop_open", &json!({}))
                .decision,
            ToolDecision::Ask
        );
        assert_eq!(
            gate.decide_mcp("deskplane", "desktop_delete", &json!({}))
                .decision,
            ToolDecision::Deny
        );
        assert!(gate.hides_mcp("deskplane", "desktop_delete"));
        assert!(!gate.hides_mcp("deskplane", "desktop_open"));
    }

    #[test]
    fn the_org_floor_beats_a_looser_agent_entry() {
        let gate = PolicyGate::from_grants(&grants(
            policies(
                vec![
                    entry("*delete*", ToolPolicy::Deny),
                    entry("desktop_open", ToolPolicy::Ask),
                ],
                vec![entry("bash", ToolPolicy::Allow)],
            ),
            Some(vec![
                McpTool::Entry(entry("desktop_delete", ToolPolicy::Allow)),
                McpTool::Entry(entry("desktop_open", ToolPolicy::Allow)),
            ]),
        ))
        .expect("a gate");
        let denied = gate.decide_mcp("deskplane", "desktop_delete", &json!({}));
        assert_eq!(denied.decision, ToolDecision::Deny);
        assert_eq!(denied.policy, "org:*delete*=deny");
        let asked = gate.decide_mcp("deskplane", "desktop_open", &json!({}));
        assert_eq!(asked.decision, ToolDecision::Ask);
        assert_eq!(asked.policy, "org:desktop_open=ask");
        // An org entry an agent tightens: the agent's deny wins.
        let gate = PolicyGate::from_grants(&grants(
            policies(
                vec![entry("bash", ToolPolicy::Ask)],
                vec![entry("bash", ToolPolicy::Deny)],
            ),
            None,
        ))
        .expect("a gate");
        assert_eq!(
            gate.decide_builtin("bash", &json!({})).decision,
            ToolDecision::Deny
        );
    }

    #[test]
    fn an_org_entry_alone_decides() {
        let gate = PolicyGate::from_grants(&grants(
            policies(vec![entry("web", ToolPolicy::Ask)], Vec::new()),
            None,
        ))
        .expect("a gate");
        let decision = gate.decide_builtin("web", &json!({}));
        assert_eq!(decision.decision, ToolDecision::Ask);
        assert_eq!(decision.policy, "org:web=ask");
        assert_eq!(
            gate.decide_builtin("bash", &json!({})).decision,
            ToolDecision::Allow,
            "an unmatched group keeps the built-in default"
        );
    }

    #[test]
    fn auto_rules_decide_per_call_and_fail_closed() {
        let gate = PolicyGate::from_grants(&grants(
            policies(
                Vec::new(),
                vec![auto(
                    "bash",
                    r#"args.command.matches("rm -rf|curl .*\\| *sh") ? "deny" : "allow""#,
                )],
            ),
            None,
        ))
        .expect("a gate");
        assert_eq!(
            gate.decide_builtin("bash", &json!({"command": "ls -la"}))
                .decision,
            ToolDecision::Allow
        );
        assert_eq!(
            gate.decide_builtin("bash", &json!({"command": "rm -rf /tmp/x"}))
                .decision,
            ToolDecision::Deny
        );
        // A rule that errors denies, and so does one answering garbage.
        let broken = PolicyGate::from_grants(&grants(
            policies(
                Vec::new(),
                vec![auto("bash", "args.missing_field.size() > 1")],
            ),
            None,
        ))
        .expect("a gate");
        assert_eq!(
            broken
                .decide_builtin("bash", &json!({"command": "ls"}))
                .decision,
            ToolDecision::Deny
        );
        let garbage = PolicyGate::from_grants(&grants(
            policies(Vec::new(), vec![auto("bash", "\"maybe\"")]),
            None,
        ))
        .expect("a gate");
        assert_eq!(
            garbage.decide_builtin("bash", &json!({})).decision,
            ToolDecision::Deny
        );
    }

    #[test]
    fn cel_rules_see_the_call_context() {
        let gate = PolicyGate::from_grants(&grants(
            policies(
                Vec::new(),
                vec![auto(
                    "files",
                    "principal == \"task:qa/e2e/researcher/01J9Z8GYB2M3N4P5Q6R7S8T9V0\" && session != \"\" && agent == \"researcher\" && task != \"\" ? \"ask\" : \"allow\"",
                )],
            ),
            None,
        ))
        .expect("a gate");
        assert_eq!(
            gate.decide_builtin("files", &json!({"path": "/workspace/x"}))
                .decision,
            ToolDecision::Ask
        );
    }

    #[test]
    fn an_auto_entry_without_a_rule_denies() {
        let entry = ToolPolicyEntry {
            name: "bash".into(),
            policy: ToolPolicy::Auto,
            when: None,
            read_only: false,
        };
        let gate = PolicyGate::from_grants(&grants(policies(Vec::new(), vec![entry]), None))
            .expect("a gate");
        assert_eq!(
            gate.decide_builtin("bash", &json!({})).decision,
            ToolDecision::Deny
        );
    }

    #[test]
    fn org_mcp_entries_match_the_bare_and_qualified_name() {
        let gate = PolicyGate::from_grants(&grants(
            policies(
                vec![entry("deskplane/desktop_open", ToolPolicy::Deny)],
                Vec::new(),
            ),
            Some(vec![McpTool::Plain("desktop_open".into())]),
        ))
        .expect("a gate");
        assert_eq!(
            gate.decide_mcp("deskplane", "desktop_open", &json!({}))
                .decision,
            ToolDecision::Deny
        );
        assert!(gate.hides_mcp("deskplane", "desktop_open"));
        // Another server's tool of the same name is untouched.
        assert_eq!(
            gate.decide_mcp("other", "desktop_open", &json!({}))
                .decision,
            ToolDecision::Ask,
            "an unmatched tool keeps the mcp default"
        );
    }
}
