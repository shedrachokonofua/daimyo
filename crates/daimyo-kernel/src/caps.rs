//! Capability coverage and monotonic narrowing (`INV-CAPS-1..3`).
//!
//! An entry is a name (`gitlab.issue_get`) or a pattern ending in `*`
//! (`gitlab.*`, `*`). A list is `None` for "whatever the enclosing ceiling
//! allows" or `Some(entries)`.

/// Whether `pattern` covers `name`: equal, or `pattern` ends in `*` and
/// `name` starts with the rest.
///
/// Postcondition: `covers(p, p)` for every `p`; `covers("*", n)` for every `n`.
pub fn covers(pattern: &str, name: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => pattern == name,
    }
}

/// Whether the entry `child` lies within the entry `parent`: a child name
/// is within a parent that covers it; a child pattern only within a parent
/// pattern at least as wide.
///
/// Postcondition (`INV-CAPS-2`): `within(p, c)` and `covers(c, n)` imply
/// `covers(p, n)`. `within` is reflexive and transitive.
pub fn within(parent: &str, child: &str) -> bool {
    match child.strip_suffix('*') {
        Some(prefix) => parent
            .strip_suffix('*')
            .is_some_and(|wide| prefix.starts_with(wide)),
        None => covers(parent, child),
    }
}

/// The index of the first `child` entry no `parent` entry contains, if any.
pub fn first_outside<P: AsRef<str>, C: AsRef<str>>(parent: &[P], child: &[C]) -> Option<usize> {
    child
        .iter()
        .position(|c| !parent.iter().any(|p| within(p.as_ref(), c.as_ref())))
}

/// One dimension narrowed: `child` within `parent`. `Err(i)` names the
/// first child entry that would widen the parent.
///
/// - `child == None` keeps the parent;
/// - `parent == None` (unbounded) accepts any child;
/// - otherwise every child entry must lie within some parent entry.
///
/// Postcondition (`INV-CAPS-1`): on `Ok(Some(r))` with `parent == Some(p)`,
/// every entry of `r` is within some entry of `p`.
pub fn narrow_list<'a, T: AsRef<str>>(
    parent: Option<&'a [T]>,
    child: Option<&'a [T]>,
) -> Result<Option<&'a [T]>, usize> {
    match (parent, child) {
        (_, None) => Ok(parent),
        (None, Some(c)) => Ok(Some(c)),
        (Some(p), Some(c)) => match first_outside(p, c) {
            Some(i) => Err(i),
            None => Ok(Some(c)),
        },
    }
}

/// Whether moving one dimension from `from` to `to` only narrows: it
/// narrows, and a bounded dimension stays bounded (`Some` never becomes
/// `None`, which would hand the decision back to a wider ceiling).
///
/// Postcondition (`INV-CAPS-3`): reflexive, and transitive across
/// `from → mid → to`.
pub fn is_narrowing_list<T: AsRef<str>>(from: Option<&[T]>, to: Option<&[T]>) -> bool {
    narrow_list(from, to).is_ok() && (from.is_none() || to.is_some())
}

/// Whether a dimension allows `entry` (`None` allows everything).
pub fn allows<T: AsRef<str>>(list: Option<&[T]>, entry: &str) -> bool {
    list.is_none_or(|list| list.iter().any(|p| covers(p.as_ref(), entry)))
}
