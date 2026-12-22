//! Workspace mount decisions (`INV-VFS-1..5`): which mount paths are well
//! formed, whether a mount lies within its ceilings, whether a mount table
//! may hold another mount, and the single-live-copy and fencing rules of a
//! writable mount. Versions, objects and materialization stay in
//! `daimyo-vfs`; persistence and the epoch sequence stay in `daimyo-store`
//! (`vfs_mounts.rs`), which call these.
//!
//! A writable mount has at most one *live copy*: the one materialization
//! (`location`) that may publish snapshots, named with the fencing `epoch`
//! it was claimed under. Epochs come from the lease fencing sequence
//! (`INV-LEASE-5`), so a newer claim always carries a larger epoch and any
//! write from an older one is refused. Read-only materializations of a
//! version are not live copies and are unlimited.

use crate::caps::covers;

/// How a mount may be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Access {
    /// Materialize and read; never snapshot.
    ReadOnly,
    /// Materialize one live copy and publish snapshots from it.
    ReadWrite,
}

impl Access {
    /// Parses the stored name (`ro` / `rw`); `None` for anything else.
    pub fn parse(s: &str) -> Option<Access> {
        match s {
            "ro" => Some(Access::ReadOnly),
            "rw" => Some(Access::ReadWrite),
            _ => None,
        }
    }

    /// The stored name.
    pub fn as_str(self) -> &'static str {
        match self {
            Access::ReadOnly => "ro",
            Access::ReadWrite => "rw",
        }
    }
}

/// Whether `path` is a well-formed mount path: absolute, `/`-separated, no
/// empty, `.` or `..` segment, no trailing `/` (except the root itself), no
/// NUL and at most [`MAX_PATH_BYTES`] bytes.
///
/// Postcondition: a valid path never escapes its root by lexical
/// resolution, so [`within`] on two valid paths is a segment comparison.
pub fn valid_path(path: &str) -> bool {
    if path.len() > MAX_PATH_BYTES || path.contains('\0') {
        return false;
    }
    let Some(rest) = path.strip_prefix('/') else {
        return false;
    };
    rest.is_empty()
        || rest
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// The longest mount path accepted, in bytes.
pub const MAX_PATH_BYTES: usize = 1024;

/// The most mounts one table holds.
pub const MAX_MOUNTS: usize = 64;

/// Whether `path` is `root` or beneath it by whole `/` segments
/// (`/work` contains `/work/a`, never `/workshop`). The root `/` contains
/// every path.
///
/// Postcondition: reflexive and transitive over valid paths.
pub fn within(root: &str, path: &str) -> bool {
    if root == "/" {
        return path.starts_with('/');
    }
    path == root
        || path
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// `path` relative to `root` when strictly beneath it (`/work`, `/work/a/b`
/// → `a/b`); `None` when it is not.
pub fn relative<'a>(root: &str, path: &'a str) -> Option<&'a str> {
    if path == root || !within(root, path) {
        return None;
    }
    if root == "/" {
        return path.strip_prefix('/');
    }
    path.strip_prefix(root)?.strip_prefix('/')
}

/// One authorized (or requested) mount, as the decisions see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Ceiling<'a> {
    /// Mount path, or the root a ceiling authorizes mounts beneath.
    pub path: &'a str,
    /// Source key (workspace:session, `repo:<name>`, `fileset:<id>`, `artifact:<id>`,
    /// `scratch`, `cache:<name>`); a ceiling may end in `*` (`repo:*`).
    pub source: &'a str,
    /// The widest access.
    pub access: Access,
}

/// Whether the ceiling `parent` contains the mount or ceiling `child`: the
/// child's path is within the parent's, its source is covered by the
/// parent's (`caps::covers`; a child pattern only under a parent pattern at
/// least as wide) and its access is no wider.
///
/// Postcondition (`INV-VFS-1`): reflexive and transitive, so ceilings
/// narrowed step by step never admit what the first one refused.
pub fn contains(parent: &Ceiling<'_>, child: &Ceiling<'_>) -> bool {
    let source = match child.source.strip_suffix('*') {
        Some(prefix) => parent
            .source
            .strip_suffix('*')
            .is_some_and(|wide| prefix.starts_with(wide)),
        None => covers(parent.source, child.source),
    };
    within(parent.path, child.path) && source && child.access <= parent.access
}

/// Whether `want` may be mounted under `ceilings` (`INV-VFS-1`): its path
/// is valid and some ceiling contains it. An empty ceiling list admits
/// nothing.
pub fn admitted(ceilings: &[Ceiling<'_>], want: &Ceiling<'_>) -> bool {
    valid_path(want.path) && ceilings.iter().any(|c| contains(c, want))
}

/// Whether moving from ceilings `from` to `to` only narrows: every entry of
/// `to` is contained by some entry of `from` (`INV-VFS-1`, as `INV-CAPS-1`
/// for capabilities). Reflexive and transitive.
pub fn narrows(from: &[Ceiling<'_>], to: &[Ceiling<'_>]) -> bool {
    to.iter().all(|t| from.iter().any(|f| contains(f, t)))
}

/// Why a mount table refuses another mount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MountRefusal {
    /// The path is not a valid mount path.
    InvalidPath,
    /// A mount already sits at exactly this path.
    Occupied,
    /// The table already holds [`MAX_MOUNTS`] mounts.
    Full,
}

/// Whether a table holding mounts at `held` may add one at `path`
/// (`INV-VFS-5`): the path is valid, not already mounted and the table is
/// not full. Nested mounts are allowed (a `cache` at `/work/repo/target`
/// inside a `repo` at `/work/repo`); the parent's snapshot excludes them
/// (see [`nested`]).
pub fn mountable(held: &[&str], path: &str) -> Result<(), MountRefusal> {
    if !valid_path(path) {
        return Err(MountRefusal::InvalidPath);
    }
    if held.contains(&path) {
        return Err(MountRefusal::Occupied);
    }
    if held.len() >= MAX_MOUNTS {
        return Err(MountRefusal::Full);
    }
    Ok(())
}

/// The paths (relative to `path`) of the mounts in `held` nested strictly
/// beneath `path`: what a snapshot or sync of `path` must leave alone,
/// because another mount owns it. Sorted and de-duplicated.
pub fn nested<'a>(held: &[&'a str], path: &str) -> Vec<&'a str> {
    let mut out: Vec<&'a str> = held.iter().filter_map(|h| relative(path, h)).collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// A live copy as the decisions see it: where it is materialized and the
/// fencing epoch it was claimed under.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Live<'a> {
    /// The materialization location (an opaque target identity).
    pub location: &'a str,
    /// The fencing epoch of the claim.
    pub epoch: u64,
}

/// Why a live-copy claim is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimRefusal {
    /// The mount is read-only: it has no live copy.
    ReadOnly,
    /// The epoch is not greater than the current live copy's.
    StaleEpoch,
}

/// The live copy after a claim by `claim` on a mount with `access` whose
/// current live copy is `current` (`INV-VFS-2`).
///
/// A claim supersedes the current copy, wherever it is: the old copy is
/// fenced off rather than asked to release, because a lost VM cannot
/// answer. The claim must carry a strictly larger epoch, so the newest
/// claim always wins and a delayed older one cannot take the mount back.
///
/// Postcondition: on `Ok(l)`, `l == claim` and `l.epoch > current.epoch`.
pub fn claim<'a>(
    access: Access,
    current: Option<Live<'_>>,
    claim: Live<'a>,
) -> Result<Live<'a>, ClaimRefusal> {
    if access != Access::ReadWrite {
        return Err(ClaimRefusal::ReadOnly);
    }
    match current {
        Some(held) if claim.epoch <= held.epoch => Err(ClaimRefusal::StaleEpoch),
        _ => Ok(claim),
    }
}

/// Why a fenced write (a snapshot publish) is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteRefusal {
    /// The mount is read-only.
    ReadOnly,
    /// The mount has no live copy: nothing may publish.
    NotLive,
    /// The writer is not the live copy's location.
    StaleLocation,
    /// The writer's epoch is not the live copy's epoch.
    StaleEpoch,
    /// The writer read a base version other than the mount's current one.
    StaleBase,
}

/// Whether `writer`, which read base version `base`, may publish a new
/// version of a mount with `access`, live copy `live` and current version
/// `current` (`INV-VFS-3`).
///
/// Exactly one writer passes for a given mount state: the one at the live
/// location, with the live epoch, that read the current version. A
/// superseded copy (older epoch), a copy elsewhere (same epoch is
/// impossible across locations, but the location is checked anyway), and
/// a writer racing a newer publish (stale base) are all refused.
///
/// Postcondition: `Ok(())` implies `live == Some(writer)` and
/// `base == current`.
pub fn check_write(
    access: Access,
    live: Option<Live<'_>>,
    current: Option<&str>,
    writer: Live<'_>,
    base: Option<&str>,
) -> Result<(), WriteRefusal> {
    if access != Access::ReadWrite {
        return Err(WriteRefusal::ReadOnly);
    }
    let Some(live) = live else {
        return Err(WriteRefusal::NotLive);
    };
    if writer.epoch != live.epoch {
        return Err(WriteRefusal::StaleEpoch);
    }
    if writer.location != live.location {
        return Err(WriteRefusal::StaleLocation);
    }
    if base != current {
        return Err(WriteRefusal::StaleBase);
    }
    Ok(())
}

/// Whether `writer` may release the live copy `live`: only the current live
/// copy itself, so a superseded copy shutting down late cannot clear its
/// successor's claim.
pub fn releasable(live: Option<Live<'_>>, writer: Live<'_>) -> bool {
    live == Some(writer)
}

/// The live copy a mount keeps when its table is restored from a checkpoint
/// or forked into another session: none (`INV-VFS-4`, after
/// `INV-REWIND-3`). The restored mount must be claimed again under a new,
/// larger epoch before anything can publish, so a copy from before the
/// restore can never write into the restored timeline.
pub fn restored(_live: Option<Live<'_>>) -> Option<Live<'static>> {
    None
}
