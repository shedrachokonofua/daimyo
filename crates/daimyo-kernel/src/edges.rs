//! Edge selection and the transition budget (`INV-INBOX-7, 8`), shared by
//! session, swarm and workflow machines. Guards are evaluated by the caller
//! (CEL, in `daimyo-machine`); the kernel decides which edge their results
//! select.

/// The index of the first edge whose guard passes. An absent guard (`None`)
/// passes; `eval` decides a present one, and its error stops the scan.
///
/// Postcondition: `Ok(Some(i))` implies every guard before `i` was present
/// and evaluated `false`; `Ok(None)` implies every guard was present and
/// `false`.
pub fn first_passing<G, E>(
    guards: impl IntoIterator<Item = Option<G>>,
    mut eval: impl FnMut(G) -> Result<bool, E>,
) -> Result<Option<usize>, E> {
    for (i, guard) in guards.into_iter().enumerate() {
        match guard {
            None => return Ok(Some(i)),
            Some(g) => {
                if eval(g)? {
                    return Ok(Some(i));
                }
            }
        }
    }
    Ok(None)
}

/// The transition budget is spent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OverBudget;

/// Where a transition to `to` lands under the budget: `(target, diverted)`,
/// `diverted` naming the original target when the budget sent the machine
/// to `on_limit`.
///
/// - a terminal `to`, or `transitions < max_transitions`: `(to, None)`;
/// - else, with an `on_limit` other than `current`: `(on_limit, Some(to))`;
/// - else `Err(OverBudget)`.
///
/// Postcondition (`INV-INBOX-8`): a non-terminal target is reached only
/// while `transitions < max_transitions`.
pub fn budgeted<'a>(
    current: &str,
    to: &'a str,
    to_is_terminal: bool,
    transitions: u64,
    max_transitions: u32,
    on_limit: Option<&'a str>,
) -> Result<(&'a str, Option<&'a str>), OverBudget> {
    if to_is_terminal || transitions < u64::from(max_transitions) {
        return Ok((to, None));
    }
    match on_limit {
        Some(limit) if limit != current => Ok((limit, Some(to))),
        _ => Err(OverBudget),
    }
}
