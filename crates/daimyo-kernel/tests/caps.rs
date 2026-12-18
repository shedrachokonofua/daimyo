//! INV-CAPS-1..3: capability coverage and narrowing, for all generated
//! entries. Entries come from a tiny alphabet so prefixes and patterns
//! collide often.

use daimyo_kernel::caps::{allows, covers, first_outside, is_narrowing_list, narrow_list, within};
use proptest::prelude::*;

fn name() -> impl Strategy<Value = String> {
    "[ab.]{0,4}"
}

fn entry() -> impl Strategy<Value = String> {
    prop_oneof![name(), name().prop_map(|n| format!("{n}*"))]
}

fn list() -> impl Strategy<Value = Option<Vec<String>>> {
    prop::option::of(prop::collection::vec(entry(), 0..5))
}

proptest! {
    /// INV-CAPS-2: `within` is sound for coverage.
    #[test]
    fn within_preserves_coverage(p in entry(), c in entry(), n in name()) {
        if within(&p, &c) && covers(&c, &n) {
            prop_assert!(covers(&p, &n));
        }
    }

    /// INV-CAPS-2: `within` is reflexive and transitive.
    #[test]
    fn within_is_a_preorder(a in entry(), b in entry(), c in entry()) {
        prop_assert!(within(&a, &a));
        if within(&a, &b) && within(&b, &c) {
            prop_assert!(within(&a, &c));
        }
    }

    /// `*` covers everything and contains every entry.
    #[test]
    fn star_is_the_top(n in name(), e in entry()) {
        prop_assert!(covers("*", &n));
        prop_assert!(within("*", &e));
    }

    /// INV-CAPS-1: narrowing never widens a bounded parent, and the
    /// offending index is exactly the first entry outside it.
    #[test]
    fn narrowing_never_widens(p in list(), c in list(), n in name()) {
        match narrow_list(p.as_deref(), c.as_deref()) {
            Ok(r) => {
                if let Some(parent) = &p {
                    let r = r.expect("a bounded parent stays bounded");
                    prop_assert_eq!(first_outside(parent, r), None);
                    // Everything the result allows, the parent allows.
                    if allows(Some(r), &n) {
                        prop_assert!(allows(Some(parent.as_slice()), &n));
                    }
                }
                if c.is_none() {
                    prop_assert_eq!(r, p.as_deref());
                }
            }
            Err(i) => {
                let (parent, child) = (p.as_ref().unwrap(), c.as_ref().unwrap());
                prop_assert_eq!(first_outside(parent, child), Some(i));
                prop_assert!(!parent.iter().any(|e| within(e, &child[i])));
            }
        }
    }

    /// INV-CAPS-3: narrowing is reflexive and composes.
    #[test]
    fn narrowing_composes(a in list(), b in list(), c in list()) {
        prop_assert!(is_narrowing_list(a.as_deref(), a.as_deref()));
        if is_narrowing_list(a.as_deref(), b.as_deref())
            && is_narrowing_list(b.as_deref(), c.as_deref())
        {
            prop_assert!(is_narrowing_list(a.as_deref(), c.as_deref()));
        }
    }

    /// A bounded dimension never becomes unbounded by narrowing.
    #[test]
    fn bounded_stays_bounded(a in prop::collection::vec(entry(), 0..4)) {
        prop_assert!(!is_narrowing_list(Some(a.as_slice()), None::<&[String]>));
    }
}
