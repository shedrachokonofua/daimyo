//! INV-VFS-1..5: mount paths, ceiling narrowing, table admission, the single
//! live copy and fenced writes, for generated inputs. Paths come from a small
//! segment alphabet so prefixes (`/a`, `/a/b`) and near-prefixes (`/a/bb`)
//! collide; sources from a small alphabet with patterns.

use daimyo_kernel::vfs::{
    Access, Ceiling, ClaimRefusal, Live, MAX_MOUNTS, MountRefusal, WriteRefusal, admitted,
    check_write, claim, contains, mountable, narrows, nested, relative, releasable, restored,
    valid_path, within,
};
use proptest::prelude::*;

fn path() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("/".to_owned()),
        prop::collection::vec(prop_oneof!["a", "b", "bb"], 1..4)
            .prop_map(|s| format!("/{}", s.join("/"))),
    ]
}

fn raw_path() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop_oneof![
            Just("a"),
            Just(""),
            Just("."),
            Just(".."),
            Just("/"),
            Just("b\0")
        ],
        0..5,
    )
    .prop_map(|s| s.concat())
}

fn source() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("repo:app".to_owned()),
        Just("repo:api".to_owned()),
        Just("repo:*".to_owned()),
        Just("repo:a*".to_owned()),
        Just("cache:target".to_owned()),
        Just("cache:*".to_owned()),
        Just("scratch".to_owned()),
        Just("*".to_owned()),
    ]
}

fn access() -> impl Strategy<Value = Access> {
    prop_oneof![Just(Access::ReadOnly), Just(Access::ReadWrite)]
}

fn ceiling() -> impl Strategy<Value = (String, String, Access)> {
    (path(), source(), access())
}

fn as_ceiling(c: &(String, String, Access)) -> Ceiling<'_> {
    Ceiling {
        path: &c.0,
        source: &c.1,
        access: c.2,
    }
}

fn location() -> impl Strategy<Value = String> {
    prop_oneof![Just("vm-a".to_owned()), Just("vm-b".to_owned())]
}

fn version() -> impl Strategy<Value = Option<String>> {
    prop::option::of(prop_oneof![Just("v1".to_owned()), Just("v2".to_owned())])
}

proptest! {
    /// Well-formed paths are exactly the absolute, segment-clean ones.
    #[test]
    fn valid_paths_are_absolute_and_clean(p in raw_path()) {
        let ok = valid_path(&p);
        let clean = p == "/" || (p.starts_with('/') && !p.contains('\0')
            && p[1..].split('/').all(|s| !s.is_empty() && s != "." && s != ".."));
        prop_assert_eq!(ok, clean);
    }

    /// `within` is reflexive, transitive and exactly a segment prefix; and
    /// `relative` is defined exactly when strictly within.
    #[test]
    fn within_is_a_segment_prefix(a in path(), b in path(), c in path()) {
        prop_assert!(within(&a, &a));
        if within(&a, &b) && within(&b, &c) {
            prop_assert!(within(&a, &c));
        }
        let segs = |s: &str| s.split('/').filter(|x| !x.is_empty()).map(str::to_owned).collect::<Vec<_>>();
        let (sa, sb) = (segs(&a), segs(&b));
        prop_assert_eq!(within(&a, &b), sa.len() <= sb.len() && sb[..sa.len()] == sa[..]);
        prop_assert_eq!(relative(&a, &b).is_some(), within(&a, &b) && a != b);
        if let Some(rest) = relative(&a, &b) {
            let rebuilt = if a == "/" { format!("/{rest}") } else { format!("{a}/{rest}") };
            prop_assert_eq!(rebuilt, b);
        }
    }

    /// INV-VFS-1: containment is reflexive and transitive, never widens
    /// access, and narrowing composes.
    #[test]
    fn containment_never_widens(a in ceiling(), b in ceiling(), c in ceiling()) {
        let (ca, cb, cc) = (as_ceiling(&a), as_ceiling(&b), as_ceiling(&c));
        prop_assert!(contains(&ca, &ca));
        if contains(&ca, &cb) {
            prop_assert!(cb.access <= ca.access);
            prop_assert!(within(ca.path, cb.path));
            if contains(&cb, &cc) {
                prop_assert!(contains(&ca, &cc));
            }
        }
    }

    /// INV-VFS-1: whatever a narrowed ceiling list admits, the list it
    /// narrowed admits too.
    #[test]
    fn narrowed_ceilings_admit_nothing_new(
        from in prop::collection::vec(ceiling(), 0..4),
        to in prop::collection::vec(ceiling(), 0..4),
        want in ceiling(),
    ) {
        let from: Vec<_> = from.iter().map(as_ceiling).collect();
        let to: Vec<_> = to.iter().map(as_ceiling).collect();
        let want = as_ceiling(&want);
        if narrows(&from, &to) && admitted(&to, &want) {
            prop_assert!(admitted(&from, &want));
        }
        prop_assert!(narrows(&from, &from));
        prop_assert!(!admitted(&[], &want));
    }

    /// INV-VFS-5: a table built by admitting mounts one at a time never
    /// holds a path twice or more than MAX_MOUNTS paths; nested lists the
    /// strictly-beneath mounts only.
    #[test]
    fn tables_hold_each_path_once(paths in prop::collection::vec(path(), 0..12)) {
        let mut held: Vec<&str> = Vec::new();
        for p in &paths {
            match mountable(&held, p) {
                Ok(()) => held.push(p),
                Err(MountRefusal::Occupied) => prop_assert!(held.contains(&p.as_str())),
                Err(other) => prop_assert!(false, "unexpected {:?}", other),
            }
        }
        let mut sorted = held.clone();
        sorted.sort_unstable();
        sorted.dedup();
        prop_assert_eq!(sorted.len(), held.len());
        for p in &held {
            for rel in nested(&held, p) {
                let full = if *p == "/" { format!("/{rel}") } else { format!("{p}/{rel}") };
                prop_assert!(held.contains(&full.as_str()) && full != *p);
            }
        }
    }

    /// INV-VFS-2: a sequence of claims keeps one live copy whose epoch only
    /// grows; read-only mounts never get one.
    #[test]
    fn claims_keep_one_live_copy_with_growing_epochs(
        mode in access(),
        claims in prop::collection::vec((location(), 0u64..8), 0..10),
    ) {
        let mut live: Option<Live<'_>> = None;
        for (loc, epoch) in &claims {
            let want = Live { location: loc, epoch: *epoch };
            match claim(mode, live, want) {
                Ok(now) => {
                    prop_assert_eq!(mode, Access::ReadWrite);
                    if let Some(before) = live {
                        prop_assert!(now.epoch > before.epoch);
                    }
                    live = Some(now);
                }
                Err(ClaimRefusal::ReadOnly) => prop_assert_eq!(mode, Access::ReadOnly),
                Err(ClaimRefusal::StaleEpoch) => {
                    prop_assert!(live.is_some_and(|l| *epoch <= l.epoch));
                }
            }
        }
        if mode == Access::ReadOnly {
            prop_assert!(live.is_none());
        }
    }

    /// INV-VFS-3: a write passes iff it comes from the live location, at the
    /// live epoch, on the current base; after a newer claim, the old copy's
    /// write is refused.
    #[test]
    fn only_the_current_live_copy_writes(
        mode in access(),
        live in prop::option::of((location(), 0u64..4)),
        current in version(),
        writer in (location(), 0u64..4),
        base in version(),
        newer in 1u64..4,
    ) {
        let live = live.as_ref().map(|(l, e)| Live { location: l, epoch: *e });
        let w = Live { location: &writer.0, epoch: writer.1 };
        let verdict = check_write(mode, live, current.as_deref(), w, base.as_deref());
        let expect = mode == Access::ReadWrite && live == Some(w) && base == current;
        prop_assert_eq!(verdict.is_ok(), expect);
        if let Err(why) = verdict {
            match why {
                WriteRefusal::ReadOnly => prop_assert_eq!(mode, Access::ReadOnly),
                WriteRefusal::NotLive => prop_assert!(live.is_none()),
                WriteRefusal::StaleEpoch => prop_assert!(live.is_some_and(|l| l.epoch != w.epoch)),
                WriteRefusal::StaleLocation => prop_assert!(live.is_some_and(|l| l.location != w.location)),
                WriteRefusal::StaleBase => prop_assert_ne!(&base, &current),
            }
        }
        if verdict.is_ok() {
            // A newer claim anywhere fences this writer off.
            let successor = Live { location: "vm-c", epoch: w.epoch + newer };
            let after = claim(mode, live, successor).expect("a larger epoch claims");
            prop_assert!(check_write(mode, Some(after), current.as_deref(), w, base.as_deref()).is_err());
            prop_assert!(!releasable(Some(after), w));
            prop_assert!(releasable(Some(after), after));
        }
    }

    /// INV-VFS-4: a restored or forked mount has no live copy, so no writer
    /// from before passes.
    #[test]
    fn a_restore_fences_every_prior_writer(
        live in prop::option::of((location(), 0u64..4)),
        current in version(),
    ) {
        let before = live.as_ref().map(|(l, e)| Live { location: l, epoch: *e });
        let after = restored(before);
        prop_assert!(after.is_none());
        if let Some(w) = before {
            prop_assert_eq!(
                check_write(Access::ReadWrite, after, current.as_deref(), w, current.as_deref()),
                Err(WriteRefusal::NotLive)
            );
        }
    }
}

#[test]
fn a_full_table_refuses() {
    let paths: Vec<String> = (0..MAX_MOUNTS).map(|i| format!("/m{i}")).collect();
    let held: Vec<&str> = paths.iter().map(String::as_str).collect();
    assert_eq!(mountable(&held, "/more"), Err(MountRefusal::Full));
    assert_eq!(mountable(&held, "/m0"), Err(MountRefusal::Occupied));
    assert_eq!(mountable(&held, "relative"), Err(MountRefusal::InvalidPath));
}

#[test]
fn a_nested_cache_is_excluded_from_its_repo() {
    let held = ["/work/repo", "/work/repo/target", "/work/repo2", "/nix"];
    assert_eq!(nested(&held, "/work/repo"), vec!["target"]);
    assert_eq!(nested(&held, "/work"), vec!["repo", "repo/target", "repo2"]);
    assert!(nested(&held, "/nix").is_empty());
}

#[test]
fn a_repo_ceiling_admits_a_narrower_mount_only() {
    let ceilings = [Ceiling {
        path: "/work",
        source: "repo:*",
        access: Access::ReadWrite,
    }];
    let mount = |path, source, access| Ceiling {
        path,
        source,
        access,
    };
    assert!(admitted(
        &ceilings,
        &mount("/work/app", "repo:app", Access::ReadWrite)
    ));
    assert!(admitted(
        &ceilings,
        &mount("/work/app", "repo:app", Access::ReadOnly)
    ));
    assert!(!admitted(
        &ceilings,
        &mount("/workshop", "repo:app", Access::ReadOnly)
    ));
    assert!(!admitted(
        &ceilings,
        &mount("/work/x", "cache:target", Access::ReadOnly)
    ));
    let ro = [Ceiling {
        access: Access::ReadOnly,
        ..ceilings[0]
    }];
    assert!(!admitted(
        &ro,
        &mount("/work/app", "repo:app", Access::ReadWrite)
    ));
}
