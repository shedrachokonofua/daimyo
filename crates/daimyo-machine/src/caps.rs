//! Monotonic capability narrowing (roadmap #7, D10).
//!
//! A capability set is a list per dimension, or `None` for "whatever the
//! enclosing ceiling allows". Narrowing intersects: a state can drop
//! entries, never add one its ceiling lacks. Tool entries may end in `*` to
//! cover a prefix (`gitlab.*`); a narrower prefix or exact name under a
//! ceiling prefix is a subset.

use crate::refusal::{Cause, Refusal};
use daimyo_kernel::caps as kernel;
use daimyo_types::machine::Capabilities;

/// Whether `name` is covered by `pattern` (exact, or a `*` prefix).
pub use daimyo_kernel::caps::covers;

/// One dimension narrowed by the kernel, its refusal named for the caller.
fn narrow_list(
    dimension: &str,
    parent: &Option<Vec<String>>,
    child: &Option<Vec<String>>,
    cause: impl FnOnce(&str) -> Cause,
) -> Result<Option<Vec<String>>, Refusal> {
    let (p, c) = (parent.as_deref(), child.as_deref());
    match kernel::narrow_list(p, c) {
        Ok(kept) => Ok(kept.map(<[String]>::to_vec)),
        Err(i) => {
            let entry = &child.as_deref().unwrap_or_default()[i];
            Err(Refusal::new(
                cause(entry),
                format!("{dimension} `{entry}` is not within the enclosing capabilities"),
            ))
        }
    }
}

/// The cause for every dimension but grants.
fn other(_: &str) -> Cause {
    Cause::CapabilityRefused
}

/// The capabilities a state runs with: `child` within `parent`. Fails,
/// naming the offending entry, when `child` would widen `parent`.
pub fn narrow(parent: &Capabilities, child: &Capabilities) -> Result<Capabilities, Refusal> {
    let grant_scope = match (&parent.grant_scope, &child.grant_scope) {
        (_, None) => parent.grant_scope.clone(),
        (None, Some(c)) => Some(c.clone()),
        (Some(p), Some(c)) => {
            // A narrowed grant spec must name a grant the parent scope has;
            // the host checks the spec itself narrows with `grant_scope`.
            for grant in c {
                if !p.iter().any(|pg| pg.name == grant.name) {
                    return Err(Refusal::new(
                        Cause::grant(&grant.name),
                        format!(
                            "grantScope `{}` is not within the enclosing capabilities",
                            grant.name
                        ),
                    ));
                }
            }
            Some(c.clone())
        }
    };
    let grants = narrow_list("grant", &parent.grants, &child.grants, Cause::grant)?;
    if let (Some(names), Some(scope)) = (&grants, &grant_scope) {
        for grant in scope {
            if !names.iter().any(|n| covers(n, &grant.name)) {
                return Err(Refusal::new(
                    Cause::grant(&grant.name),
                    format!(
                        "grantScope `{}` names a grant the state does not keep",
                        grant.name
                    ),
                ));
            }
        }
    }
    Ok(Capabilities {
        grants,
        grant_scope,
        tools: narrow_list("tool", &parent.tools, &child.tools, other)?,
        operations: narrow_list("operation", &parent.operations, &child.operations, other)?,
        message_targets: narrow_list(
            "message target",
            &parent.message_targets,
            &child.message_targets,
            other,
        )?,
        db_profiles: narrow_list("db profile", &parent.db_profiles, &child.db_profiles, other)?,
    })
}

/// Whether `caps` allow `entry` in a dimension (`None` allows everything).
pub fn allows(list: &Option<Vec<String>>, entry: &str) -> bool {
    kernel::allows(list.as_deref(), entry)
}

/// Whether moving from `from` to `to` only narrows: what a host must hold
/// before it may apply `to` without an `isolated` context or approval (D10).
pub fn is_narrowing(from: &Capabilities, to: &Capabilities) -> bool {
    narrow(from, to).is_ok()
        && (from.grant_scope.is_none() || to.grant_scope.is_some())
        && [
            (&from.grants, &to.grants),
            (&from.tools, &to.tools),
            (&from.operations, &to.operations),
            (&from.message_targets, &to.message_targets),
            (&from.db_profiles, &to.db_profiles),
        ]
        .iter()
        .all(|(f, t)| kernel::is_narrowing_list(f.as_deref(), t.as_deref()))
}

/// Every action a definition can take: state entries and handler actions.
pub fn all_actions(
    def: &daimyo_types::machine::MachineDef,
) -> impl Iterator<Item = &daimyo_types::machine::Action> {
    def.states
        .values()
        .flat_map(|state| state_actions(def, state))
}

/// Actions reached from this state, including nested group bodies.
/// Admission separately rejects every invalid expansion.
pub fn state_actions<'a>(
    def: &'a daimyo_types::machine::MachineDef,
    state: &'a daimyo_types::machine::StateDef,
) -> impl Iterator<Item = &'a daimyo_types::machine::Action> {
    std::iter::once(&state.enter)
        .chain(state.on.iter().map(|h| &h.actions))
        .flat_map(|actions| crate::groups::expand(def, actions, "").unwrap_or_default())
        .filter_map(|(_, s)| {
            if let crate::groups::Step::Action(a) = s {
                Some(a)
            } else {
                None
            }
        })
}

/// Grants bound to leases (D7), by lease name.
pub fn lease_bound_grants(
    def: &daimyo_types::machine::MachineDef,
) -> std::collections::BTreeMap<String, std::collections::BTreeSet<String>> {
    let mut out: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
        Default::default();
    for action in all_actions(def) {
        if let daimyo_types::machine::Action::AcquireLease(a) = action
            && let Some(grants) = &a.grants
        {
            out.entry(a.name.clone())
                .or_default()
                .extend(grants.iter().cloned());
        }
    }
    out
}

/// The lease-bound grants a turn may not hold: those bound to some lease and
/// not to any lease the machine holds now (by name).
pub fn withheld_grants(def: &daimyo_types::machine::MachineDef, held: &[String]) -> Vec<String> {
    let bound = lease_bound_grants(def);
    let granted: std::collections::BTreeSet<&String> = bound
        .iter()
        .filter(|(lease, _)| held.contains(lease))
        .flat_map(|(_, grants)| grants)
        .collect();
    let mut out: Vec<String> = bound
        .values()
        .flatten()
        .filter(|g| !granted.contains(g))
        .cloned()
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Applies a turn's capabilities to the grants its session holds (roadmap
/// #7): `grants` keeps the named grants; `tools` keeps, per MCP grant, only
/// the tools named `<grant>.<tool>` (or `<grant>.*`, or `*` for all). A tool
/// entry that names no MCP grant is refused: it would allow nothing, and
/// harness-native tools are governed by the operation, not by grants, so
/// silently ignoring it would be a capability that fails open.
pub fn apply_to_grants(
    caps: &Capabilities,
    grants: &[daimyo_types::crd::GrantSpec],
) -> Result<Vec<daimyo_types::crd::GrantSpec>, String> {
    use daimyo_types::tool_policy::McpTool;
    let mut kept: Vec<daimyo_types::crd::GrantSpec> = grants
        .iter()
        .filter(|g| allows(&caps.grants, &g.name))
        .cloned()
        .collect();
    let Some(tools) = &caps.tools else {
        return Ok(kept);
    };
    for entry in tools {
        let names_a_grant = entry == "*"
            || kept.iter().any(|g| {
                g.mcp.is_some()
                    && entry
                        .strip_prefix(g.name.as_str())
                        .is_some_and(|rest| rest.starts_with('.'))
            });
        if !names_a_grant {
            return Err(format!(
                "tool capability `{entry}` names no MCP grant this turn holds (use `<grant>.<tool>`)"
            ));
        }
    }
    let all = tools.iter().any(|t| t == "*");
    let mut out = Vec::with_capacity(kept.len());
    for mut grant in kept.drain(..) {
        let Some(mcp) = grant.mcp.as_mut() else {
            out.push(grant);
            continue;
        };
        let prefix = format!("{}.", grant.name);
        let wanted: Vec<&str> = tools
            .iter()
            .filter_map(|t| t.strip_prefix(prefix.as_str()))
            .collect();
        if all || wanted.contains(&"*") {
            out.push(grant);
            continue;
        }
        if wanted.is_empty() {
            // None of this server's tools are allowed: drop the grant.
            continue;
        }
        let narrowed: Vec<McpTool> = match &mcp.tools {
            // The server allowed everything: allow exactly the named tools.
            None => wanted
                .iter()
                .map(|w| McpTool::Plain((*w).to_owned()))
                .collect(),
            Some(existing) => {
                let mut out: Vec<McpTool> = Vec::new();
                for w in &wanted {
                    // Each wanted tool keeps the policy of the entry covering it.
                    if let Some(entry) = existing.iter().find(|e| covers(e.name(), w)) {
                        let mut entry = entry.entry();
                        entry.name = (*w).to_owned();
                        out.push(McpTool::Entry(entry));
                    }
                }
                // Existing entries a wanted prefix covers stay as they are.
                for e in existing {
                    if wanted
                        .iter()
                        .any(|w| w.ends_with('*') && covers(w, e.name()))
                        && !out.iter().any(|o| o.name() == e.name())
                    {
                        out.push(e.clone());
                    }
                }
                out
            }
        };
        if narrowed.is_empty() {
            continue;
        }
        mcp.tools = Some(narrowed);
        out.push(grant);
    }
    Ok(out)
}

#[cfg(test)]
mod grant_tests {
    use super::*;
    use daimyo_types::crd::GrantSpec;
    use serde_json::json;

    #[test]
    fn lease_bound_grants_are_withheld_until_a_binding_lease_is_held() {
        let def: daimyo_types::machine::MachineDef = serde_json::from_value(json!({
            "initial": "a",
            "states": {
                "a": {"enter": [{"acquireLease": {"name": "deploy", "resource": "env/prod",
                                                  "grants": ["prod-kube", "pager"]}}],
                      "on": [{"event": {"kind": "signal", "name": "x"}, "to": "b",
                              "actions": [{"acquireLease": {"name": "page", "resource": "oncall",
                                                            "grants": ["pager"]}}]}]},
                "b": {"terminal": true}
            }
        }))
        .unwrap();
        assert_eq!(withheld_grants(&def, &[]), vec!["pager", "prod-kube"]);
        assert_eq!(withheld_grants(&def, &["page".into()]), vec!["prod-kube"]);
        assert!(withheld_grants(&def, &["deploy".into()]).is_empty());
    }

    fn grants() -> Vec<GrantSpec> {
        serde_json::from_value(json!([
            {"name": "gitlab", "mcp": {"url": "https://gl.example/mcp"}},
            {"name": "jira", "mcp": {"url": "https://jira.example/mcp",
                                     "tools": ["issue_*", {"name": "admin_delete", "policy": "deny"}]}},
            {"name": "llm", "model": {"models": ["m"]}}
        ]))
        .expect("grants")
    }

    fn names(gs: &[GrantSpec]) -> Vec<&str> {
        gs.iter().map(|g| g.name.as_str()).collect()
    }

    #[test]
    fn grant_names_filter_and_tools_narrow_mcp_servers() {
        let caps = Capabilities {
            grants: Some(vec!["gitlab".into(), "jira".into(), "llm".into()]),
            tools: Some(vec!["gitlab.read_file".into(), "jira.issue_get".into()]),
            ..Default::default()
        };
        let out = apply_to_grants(&caps, &grants()).expect("narrowed");
        assert_eq!(
            names(&out),
            vec!["gitlab", "jira", "llm"],
            "non-MCP grants are untouched"
        );
        let gl: Vec<String> = out[0]
            .mcp
            .as_ref()
            .unwrap()
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .map(|t| t.name().to_owned())
            .collect();
        assert_eq!(gl, vec!["read_file"]);
        let jira: Vec<String> = out[1]
            .mcp
            .as_ref()
            .unwrap()
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .map(|t| t.name().to_owned())
            .collect();
        assert_eq!(
            jira,
            vec!["issue_get"],
            "narrowed under the server's own glob"
        );
    }

    #[test]
    fn a_server_with_no_named_tool_is_dropped_and_unknown_entries_refuse() {
        let caps = Capabilities {
            tools: Some(vec!["gitlab.*".into()]),
            ..Default::default()
        };
        let out = apply_to_grants(&caps, &grants()).expect("narrowed");
        assert_eq!(names(&out), vec!["gitlab", "llm"]);
        assert!(
            out[0].mcp.as_ref().unwrap().tools.is_none(),
            "gitlab.* keeps everything"
        );
        let bad = Capabilities {
            tools: Some(vec!["bash".into()]),
            ..Default::default()
        };
        assert!(
            apply_to_grants(&bad, &grants()).is_err(),
            "a harness tool is not a grant"
        );
        let only_llm = Capabilities {
            grants: Some(vec!["llm".into()]),
            ..Default::default()
        };
        assert_eq!(
            names(&apply_to_grants(&only_llm, &grants()).unwrap()),
            vec!["llm"]
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn caps(tools: Option<&[&str]>) -> Capabilities {
        Capabilities {
            tools: tools.map(|t| t.iter().map(|s| s.to_string()).collect()),
            ..Default::default()
        }
    }

    #[test]
    fn a_state_can_drop_but_never_add() {
        let parent = caps(Some(&["gitlab.*", "fs.read"]));
        assert!(narrow(&parent, &caps(Some(&["gitlab.read_file"]))).is_ok());
        assert!(narrow(&parent, &caps(Some(&["gitlab.mr.*"]))).is_ok());
        let err = narrow(&parent, &caps(Some(&["fs.write"]))).unwrap_err();
        assert!(err.detail.contains("fs.write"));
        assert!(narrow(&caps(Some(&["gitlab.read"])), &caps(Some(&["gitlab.*"]))).is_err());
        // Inheriting keeps the parent.
        assert_eq!(narrow(&parent, &caps(None)).unwrap(), parent);
    }

    #[test]
    fn widening_from_unrestricted_is_not_narrowing() {
        let restricted = caps(Some(&["a"]));
        assert!(is_narrowing(&caps(None), &restricted));
        assert!(!is_narrowing(&restricted, &caps(None)));
        assert!(!is_narrowing(&restricted, &caps(Some(&["a", "b"]))));
        assert!(is_narrowing(&restricted, &restricted));
    }

    proptest! {
        /// Narrowing is monotonic: the result is always within both inputs.
        #[test]
        fn narrowed_sets_stay_within_the_parent(
            parent in proptest::collection::vec("[a-c]{1,2}\\*?", 1..5),
            child in proptest::collection::vec("[a-c]{1,2}\\*?", 0..5),
        ) {
            let p = Capabilities { tools: Some(parent.clone()), ..Default::default() };
            let c = Capabilities { tools: Some(child.clone()), ..Default::default() };
            if let Ok(n) = narrow(&p, &c) {
                for t in n.tools.unwrap() {
                    let probe = t.trim_end_matches('*').to_owned() + "x";
                    prop_assert!(allows(&p.tools, &probe) || allows(&p.tools, t.trim_end_matches('*')));
                }
            }
        }
    }
}
