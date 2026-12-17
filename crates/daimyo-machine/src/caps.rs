//! Monotonic capability narrowing (roadmap #7, D10).
//!
//! A capability set is a list per dimension, or `None` for "whatever the
//! enclosing ceiling allows". Narrowing intersects: a state can drop
//! entries, never add one its ceiling lacks. Tool entries may end in `*` to
//! cover a prefix (`gitlab.*`); a narrower prefix or exact name under a
//! ceiling prefix is a subset.

use daimyo_types::machine::Capabilities;

/// Whether `name` is covered by `pattern` (exact, or a `*` prefix).
pub fn covers(pattern: &str, name: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => pattern == name,
    }
}

/// Whether every entry of `child` is covered by some entry of `parent`.
fn subset(parent: &[String], child: &[String]) -> Result<(), String> {
    for entry in child {
        // A child prefix is covered only by a parent prefix at least as wide.
        let ok = parent.iter().any(|p| match entry.strip_suffix('*') {
            Some(prefix) => p.strip_suffix('*').is_some_and(|pp| prefix.starts_with(pp)),
            None => covers(p, entry),
        });
        if !ok {
            return Err(entry.clone());
        }
    }
    Ok(())
}

fn narrow_list(
    dimension: &str,
    parent: &Option<Vec<String>>,
    child: &Option<Vec<String>>,
) -> Result<Option<Vec<String>>, String> {
    match (parent, child) {
        (_, None) => Ok(parent.clone()),
        (None, Some(c)) => Ok(Some(c.clone())),
        (Some(p), Some(c)) => {
            subset(p, c).map_err(|entry| {
                format!("{dimension} `{entry}` is not within the enclosing capabilities")
            })?;
            Ok(Some(c.clone()))
        }
    }
}

/// The capabilities a state runs with: `child` within `parent`. Fails,
/// naming the offending entry, when `child` would widen `parent`.
pub fn narrow(parent: &Capabilities, child: &Capabilities) -> Result<Capabilities, String> {
    let grant_scope = match (&parent.grant_scope, &child.grant_scope) {
        (_, None) => parent.grant_scope.clone(),
        (None, Some(c)) => Some(c.clone()),
        (Some(p), Some(c)) => {
            // A narrowed grant spec must name a grant the parent scope has;
            // the host checks the spec itself narrows with `grant_scope`.
            for grant in c {
                if !p.iter().any(|pg| pg.name == grant.name) {
                    return Err(format!(
                        "grantScope `{}` is not within the enclosing capabilities",
                        grant.name
                    ));
                }
            }
            Some(c.clone())
        }
    };
    let grants = narrow_list("grant", &parent.grants, &child.grants)?;
    if let (Some(names), Some(scope)) = (&grants, &grant_scope) {
        for grant in scope {
            if !names.iter().any(|n| covers(n, &grant.name)) {
                return Err(format!(
                    "grantScope `{}` names a grant the state does not keep",
                    grant.name
                ));
            }
        }
    }
    Ok(Capabilities {
        grants,
        grant_scope,
        tools: narrow_list("tool", &parent.tools, &child.tools)?,
        operations: narrow_list("operation", &parent.operations, &child.operations)?,
        message_targets: narrow_list(
            "message target",
            &parent.message_targets,
            &child.message_targets,
        )?,
        db_profiles: narrow_list("db profile", &parent.db_profiles, &child.db_profiles)?,
    })
}

/// Whether `caps` allow `entry` in a dimension (`None` allows everything).
pub fn allows(list: &Option<Vec<String>>, entry: &str) -> bool {
    list.as_ref()
        .is_none_or(|list| list.iter().any(|p| covers(p, entry)))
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
        .all(|(f, t)| f.is_none() || t.is_some())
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
        assert!(err.contains("fs.write"));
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
