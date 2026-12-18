//! Role pool sizing for `scaleOn: board` (`INV-BOARD-6`): how many members
//! a swarm machine's reconciler recruits on one pass.

/// How many members to recruit this pass.
///
/// `queued` counts the role's open, unassigned items; `capacity` the role's
/// members that hold no item, whether idle or still booting; `size` the
/// role's members; `max` its ceiling. Busy members are not capacity: a
/// member waiting on its own item takes no new one.
///
/// Postconditions: the result is at most `queued - capacity` and at most
/// `max - size` (zero when `size >= max`), and it is that minimum. Once
/// the recruits join, they are capacity, so the next pass over the same
/// queue recruits nothing.
pub fn growth(queued: usize, capacity: usize, size: u32, max: u32) -> usize {
    let waiting = queued.saturating_sub(capacity);
    let room = usize::try_from(max.saturating_sub(size)).unwrap_or(usize::MAX);
    waiting.min(room)
}
