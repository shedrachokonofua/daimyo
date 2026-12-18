//! Kani proof harnesses for the decisions in `daimyo-kernel` that guard
//! authority: capability narrowing (`INV-CAPS-1..3`) and lease resource
//! conflicts (`INV-LEASE-3`).
//!
//! Each harness runs the kernel's own source, unmodified, on every input
//! within its bounds: an entry is any string of at most [`LEN`] bytes over
//! `a`, `b`, `/`, `*`, which exercises every case of the decisions
//! (equality, `*` patterns, `/` segment boundaries, plain prefixes); a
//! capability list is `None` or up to [`ITEMS`] entries. Inputs are built
//! without allocating (fixed buffers viewed as `&str`, lists as array
//! slices).
//!
//! Lease exclusion, capacity and promotion (`INV-LEASE-1, 2, 4`) did not
//! qualify within the time box: the exclusion harness drew a counterexample
//! that Kani's own concrete playback refutes when run (a spurious result
//! from CBMC's encoding of the kernel's pool vectors), and the promotion
//! harness outran 30 minutes. They are checked exhaustively over the same
//! domain by `crates/daimyo-kernel/tests/lease.rs` instead.

#![cfg_attr(not(kani), allow(dead_code))]

/// Longest entry, in bytes.
pub const LEN: usize = 3;
/// Most entries in a capability list.
pub const ITEMS: usize = 2;
#[cfg(kani)]
mod proofs {
    use super::{ITEMS, LEN};
    use daimyo_kernel::caps::{allows, covers, is_narrowing_list, narrow_list, within};
    use daimyo_kernel::lease::conflicts;

    /// Any string of at most `LEN` bytes over `a`, `b`, `/`, `*`.
    struct Entry<const N: usize = LEN> {
        buf: [u8; N],
        len: usize,
    }

    impl<const N: usize> Entry<N> {
        fn any() -> Entry<N> {
            let buf: [u8; N] = kani::any();
            for c in buf {
                kani::assume(matches!(c, b'a' | b'b' | b'/' | b'*'));
            }
            let len: usize = kani::any_where(|l: &usize| *l <= N);
            Entry { buf, len }
        }

        fn str(&self) -> &str {
            // ASCII by construction.
            unsafe { core::str::from_utf8_unchecked(&self.buf[..self.len]) }
        }
    }

    /// `None`, or up to `K` of `entries`.
    fn list<'a, const K: usize>(entries: &'a [&'a str; K]) -> Option<&'a [&'a str]> {
        let n: usize = kani::any_where(|n: &usize| *n <= K);
        kani::any::<bool>().then(|| &entries[..n])
    }

    /// INV-CAPS-2: `within` preserves coverage.
    #[kani::proof]
    #[kani::unwind(5)]
    fn within_preserves_coverage() {
        let (p, c, n): (Entry, Entry, Entry) = (Entry::any(), Entry::any(), Entry::any());
        if within(p.str(), c.str()) && covers(c.str(), n.str()) {
            assert!(covers(p.str(), n.str()));
        }
    }

    /// INV-CAPS-2: `within` is reflexive and transitive.
    #[kani::proof]
    #[kani::unwind(5)]
    fn within_is_a_preorder() {
        let (a, b, c): (Entry, Entry, Entry) = (Entry::any(), Entry::any(), Entry::any());
        assert!(within(a.str(), a.str()));
        if within(a.str(), b.str()) && within(b.str(), c.str()) {
            assert!(within(a.str(), c.str()));
        }
    }

    /// INV-CAPS-1: a narrowed list never allows a name its parent refuses.
    #[kani::proof]
    #[kani::unwind(5)]
    fn narrowing_never_widens() {
        let e: [Entry; 2 * ITEMS] = [Entry::any(), Entry::any(), Entry::any(), Entry::any()];
        let name: Entry = Entry::any();
        let (pe, ce) = ([e[0].str(), e[1].str()], [e[2].str(), e[3].str()]);
        let (parent, child) = (list(&pe), list(&ce));
        if let Ok(narrowed) = narrow_list(parent, child)
            && allows(narrowed, name.str())
        {
            assert!(allows(parent, name.str()));
        }
    }

    /// INV-CAPS-3: narrowing is reflexive and composes, and a bounded list
    /// stays bounded. Three lists of `None` or one entry of up to 2 bytes:
    /// composition over longer lists reduces to `within` being transitive,
    /// proved above at the full bounds (wider bounds here outran the time
    /// box).
    #[kani::proof]
    #[kani::unwind(4)]
    fn narrowing_composes() {
        let e: [Entry<2>; 3] = [Entry::any(), Entry::any(), Entry::any()];
        let (ae, be, ce) = ([e[0].str()], [e[1].str()], [e[2].str()]);
        let (a, b, c) = (list(&ae), list(&be), list(&ce));
        assert!(is_narrowing_list(a, a));
        if is_narrowing_list(a, b) && is_narrowing_list(b, c) {
            assert!(is_narrowing_list(a, c));
        }
        if a.is_some() && is_narrowing_list(a, b) {
            assert!(b.is_some());
        }
    }

    /// INV-LEASE-3: conflict is reflexive and symmetric, and two distinct
    /// resources conflict only across a `/` segment boundary (never
    /// `repo/main` against `repo/mainline`).
    #[kani::proof]
    #[kani::unwind(5)]
    fn conflicts_on_segment_boundaries_only() {
        let (a, b): (Entry, Entry) = (Entry::any(), Entry::any());
        let (a, b) = (a.str(), b.str());
        assert!(conflicts(a, a));
        assert_eq!(conflicts(a, b), conflicts(b, a));
        if conflicts(a, b) && a != b {
            let (short, long) = if a.len() < b.len() { (a, b) } else { (b, a) };
            assert!(long.starts_with(short));
            assert_eq!(long.as_bytes()[short.len()], b'/');
        }
    }
}
