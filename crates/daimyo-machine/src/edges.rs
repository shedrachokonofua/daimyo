//! Edge selection shared with the workflow host (roadmap #1).
//!
//! Workflow machines (`graph.rs`) keep their own visit model, but pick an
//! edge and apply the transition budget the same way session and swarm
//! machines do. These helpers are that shared rule.

use daimyo_expr::{Expr, Scope};

/// The index of the first edge whose guard passes (an absent guard passes).
pub fn first_passing<'a>(
    guards: impl IntoIterator<Item = Option<&'a str>>,
    scope: &Scope,
    role: &str,
) -> Result<Option<usize>, String> {
    for (i, guard) in guards.into_iter().enumerate() {
        match guard {
            None => return Ok(Some(i)),
            Some(expr) => {
                if Expr::compile(expr)
                    .map_err(|e| e.to_string())?
                    .eval_bool(scope, role)
                    .map_err(|e| e.to_string())?
                {
                    return Ok(Some(i));
                }
            }
        }
    }
    Ok(None)
}

/// Where a transition to `to` lands under the budget: `(target, diverted)`.
/// `diverted` names the original target when the budget sent the machine to
/// `on_limit` instead. Terminal targets are always allowed.
pub fn budgeted<'a>(
    current: &str,
    to: &'a str,
    to_is_terminal: bool,
    transitions: u64,
    max_transitions: u32,
    on_limit: Option<&'a str>,
) -> Result<(&'a str, Option<&'a str>), String> {
    if to_is_terminal || transitions < u64::from(max_transitions) {
        return Ok((to, None));
    }
    match on_limit {
        Some(limit) if limit != current => Ok((limit, Some(to))),
        _ => Err("max_transitions".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn first_true_guard_wins_and_absent_guards_pass() {
        let scope = Scope::new().with_input(json!({"n": 2}));
        assert_eq!(
            first_passing(
                [Some("input.n > 5"), Some("input.n == 2"), None],
                &scope,
                "t"
            )
            .unwrap(),
            Some(1)
        );
        assert_eq!(
            first_passing([Some("false"), None], &scope, "t").unwrap(),
            Some(1)
        );
        assert_eq!(first_passing([Some("false")], &scope, "t").unwrap(), None);
        assert!(first_passing([Some("input.missing.x")], &scope, "t").is_err());
    }

    #[test]
    fn the_budget_diverts_or_fails() {
        assert_eq!(budgeted("a", "b", false, 0, 1, None).unwrap(), ("b", None));
        assert_eq!(
            budgeted("a", "b", false, 1, 1, Some("end")).unwrap(),
            ("end", Some("b"))
        );
        assert_eq!(
            budgeted("a", "end", true, 9, 1, None).unwrap(),
            ("end", None)
        );
        assert!(budgeted("end", "b", false, 1, 1, Some("end")).is_err());
        assert!(budgeted("a", "b", false, 1, 1, None).is_err());
    }
}
