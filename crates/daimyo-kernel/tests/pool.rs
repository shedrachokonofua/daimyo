//! INV-BOARD-6: `scaleOn: board` grows by what waits, within `max`, once.

use daimyo_kernel::pool::growth;
use proptest::prelude::*;

proptest! {
    /// The pool never exceeds `max`, never recruits more than the items no
    /// free member takes, and recruits exactly that within the room left.
    #[test]
    fn growth_fills_the_queue_within_max(
        queued in 0usize..64, capacity in 0usize..64, size in 0u32..64, max in 0u32..64,
    ) {
        let g = growth(queued, capacity, size, max);
        prop_assert!(g <= queued.saturating_sub(capacity));
        prop_assert!(u64::from(size) + g as u64 <= u64::from(max.max(size)));
        prop_assert_eq!(g, queued.saturating_sub(capacity).min(max.saturating_sub(size) as usize));
    }

    /// A second pass while the recruits are still booting (free, so
    /// capacity) recruits nothing: no double recruit across ticks.
    #[test]
    fn a_second_pass_recruits_nothing(
        queued in 0usize..64, capacity in 0usize..64, size in 0u32..64, max in 0u32..64,
    ) {
        let g = growth(queued, capacity, size, max);
        let again = growth(queued, capacity + g, size + g as u32, max);
        prop_assert_eq!(again, 0);
    }

    /// Busy members are not capacity: however many are busy, an item that
    /// no free member can take recruits while room remains.
    #[test]
    fn busy_members_never_block_growth(busy in 1u32..32, queued in 1usize..32) {
        prop_assert_eq!(growth(queued, 0, busy, busy + queued as u32), queued);
    }
}

/// The reported case: one builder busy on CI, a second build queued, room
/// for two. The old rule (`queued - pool`) recruited nothing.
#[test]
fn one_busy_builder_does_not_strand_the_next_build() {
    assert_eq!(growth(1, 0, 1, 2), 1);
}
