//! The session mount table: what a session's workspace is made of.
//!
//! A [`MountTable`] is a plain serializable value, so it is what a session
//! checkpoint stores (roadmap #41's `workspaceMountManifest`) and what
//! `daimyo_store::vfs` persists row by row. Its rules are the kernel's
//! (`daimyo_kernel::vfs`): every change here goes through them.

use daimyo_kernel::vfs::{self as rules, Access, Ceiling, Live};
use serde::{Deserialize, Serialize};

use crate::error::{Result, VfsError};
use crate::filter::{Exclusions, Filter};
use crate::version::VersionId;

/// Where a mount's files come from.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum MountSource {
    /// Private, versioned session working tree. No external repository grant.
    Workspace,
    /// A Git repository working tree (`.git` included); Git stays the
    /// publication protocol (D13), the mount is the working copy.
    Repo {
        /// The repository name the session's grants know it by.
        name: String,
    },
    /// An immutable file set (§8.6).
    Fileset {
        /// The file set id.
        id: String,
    },
    /// A task artifact.
    Artifact {
        /// The artifact reference.
        id: String,
    },
    /// Session-local scratch space: never snapshotted, never shared.
    Scratch,
    /// A disposable build cache (`target/`, `/nix`, sccache): local-only,
    /// never snapshotted.
    Cache {
        /// The cache name.
        name: String,
    },
}

impl MountSource {
    /// The key ceilings match (workspace:session, `repo:<name>`, `fileset:<id>`,
    /// `artifact:<id>`, `scratch`, `cache:<name>`).
    pub fn key(&self) -> String {
        match self {
            MountSource::Workspace => "workspace:session".to_owned(),
            MountSource::Repo { name } => format!("repo:{name}"),
            MountSource::Fileset { id } => format!("fileset:{id}"),
            MountSource::Artifact { id } => format!("artifact:{id}"),
            MountSource::Scratch => "scratch".to_owned(),
            MountSource::Cache { name } => format!("cache:{name}"),
        }
    }

    /// The stored kind name.
    pub fn kind(&self) -> &'static str {
        match self {
            MountSource::Workspace => "workspace",
            MountSource::Repo { .. } => "repo",
            MountSource::Fileset { .. } => "fileset",
            MountSource::Artifact { .. } => "artifact",
            MountSource::Scratch => "scratch",
            MountSource::Cache { .. } => "cache",
        }
    }

    /// The stored name (`None` for scratch).
    pub fn name(&self) -> Option<&str> {
        match self {
            MountSource::Workspace => Some("session"),
            MountSource::Repo { name } | MountSource::Cache { name } => Some(name),
            MountSource::Fileset { id } | MountSource::Artifact { id } => Some(id),
            MountSource::Scratch => None,
        }
    }

    /// Rebuilds a source from its stored kind and name.
    pub fn from_parts(kind: &str, name: Option<&str>) -> Option<MountSource> {
        let name = || name.map(str::to_owned);
        Some(match kind {
            "workspace" if name()? == "session" => MountSource::Workspace,
            "repo" => MountSource::Repo { name: name()? },
            "fileset" => MountSource::Fileset { id: name()? },
            "artifact" => MountSource::Artifact { id: name()? },
            "scratch" => MountSource::Scratch,
            "cache" => MountSource::Cache { name: name()? },
            _ => return None,
        })
    }

    /// Whether the source is local-only: no versions, no snapshots, no
    /// live copy; materialized empty wherever the session runs.
    pub fn local_only(&self) -> bool {
        matches!(self, MountSource::Scratch | MountSource::Cache { .. })
    }
}

/// Read-only or read-write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MountMode {
    /// Materialize and read only.
    Ro,
    /// One live copy that publishes snapshots.
    Rw,
}

impl MountMode {
    /// The kernel's access.
    pub fn access(self) -> Access {
        match self {
            MountMode::Ro => Access::ReadOnly,
            MountMode::Rw => Access::ReadWrite,
        }
    }

    /// From the kernel's access.
    pub fn from_access(access: Access) -> MountMode {
        match access {
            Access::ReadOnly => MountMode::Ro,
            Access::ReadWrite => MountMode::Rw,
        }
    }
}

/// The one live materialization of a writable mount and its fencing epoch.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveAt {
    /// The target's [`location`](crate::MaterializationTarget::location).
    pub location: String,
    /// The fencing epoch of the claim (a `lease_fencing_tokens` value).
    pub epoch: u64,
}

impl LiveAt {
    /// The kernel's view.
    pub fn as_live(&self) -> Live<'_> {
        Live {
            location: &self.location,
            epoch: self.epoch,
        }
    }
}

/// One mount of a session's workspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Mount {
    /// Absolute mount path (`/work/app`).
    pub path: String,
    /// Where the files come from.
    pub source: MountSource,
    /// The current version; `None` is empty (and always for local-only
    /// sources).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<VersionId>,
    /// `ro` or `rw`.
    pub mode: MountMode,
    /// The owning session.
    pub owner: String,
    /// The live copy of a writable mount.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_at: Option<LiveAt>,
    /// What snapshots and syncs leave out.
    #[serde(default)]
    pub exclusions: Exclusions,
}

impl Mount {
    /// The kernel's view of the mount as a requested ceiling.
    pub fn as_ceiling<'a>(&'a self, source_key: &'a str) -> Ceiling<'a> {
        Ceiling {
            path: &self.path,
            source: source_key,
            access: self.mode.access(),
        }
    }
}

/// One authorized mount root: mounts beneath `path` whose source key the
/// `source` pattern covers, up to `mode`. Derived from the session's grants
/// and narrowed by machine state (D10, D15).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountCeiling {
    /// The root path.
    pub path: String,
    /// The source pattern (`repo:*`, `cache:target`, `*`).
    pub source: String,
    /// The widest mode.
    pub mode: MountMode,
}

impl MountCeiling {
    /// The kernel's view.
    pub fn as_ceiling(&self) -> Ceiling<'_> {
        Ceiling {
            path: &self.path,
            source: &self.source,
            access: self.mode.access(),
        }
    }
}

/// What to mount.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountSpec {
    /// Absolute mount path.
    pub path: String,
    /// The source.
    pub source: MountSource,
    /// The version to start from (`None`: empty).
    #[serde(default)]
    pub version: Option<VersionId>,
    /// `ro` or `rw`.
    pub mode: MountMode,
    /// What snapshots and syncs leave out.
    #[serde(default)]
    pub exclusions: Exclusions,
}

/// A session's mounts, sorted by path.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountTable {
    /// The owning session.
    pub owner: String,
    /// The mounts, sorted by path, one per path.
    pub mounts: Vec<Mount>,
}

impl MountTable {
    /// An empty table owned by `owner`.
    pub fn new(owner: impl Into<String>) -> MountTable {
        MountTable {
            owner: owner.into(),
            mounts: Vec::new(),
        }
    }

    /// The mount at `path`.
    pub fn get(&self, path: &str) -> Option<&Mount> {
        self.position(path).ok().map(|i| &self.mounts[i])
    }

    fn get_mut(&mut self, path: &str) -> Result<&mut Mount> {
        match self.position(path) {
            Ok(i) => Ok(&mut self.mounts[i]),
            Err(_) => Err(VfsError::NoMount(path.to_owned())),
        }
    }

    fn position(&self, path: &str) -> std::result::Result<usize, usize> {
        self.mounts.binary_search_by(|m| m.path.as_str().cmp(path))
    }

    fn paths(&self) -> Vec<&str> {
        self.mounts.iter().map(|m| m.path.as_str()).collect()
    }

    /// Adds a mount within `ceilings` (`INV-VFS-1`, `INV-VFS-5`).
    /// Local-only sources start empty: a version on them is refused.
    pub fn mount(&mut self, spec: MountSpec, ceilings: &[MountCeiling]) -> Result<&Mount> {
        let key = spec.source.key();
        let want = Ceiling {
            path: &spec.path,
            source: &key,
            access: spec.mode.access(),
        };
        let ceilings: Vec<Ceiling<'_>> = ceilings.iter().map(MountCeiling::as_ceiling).collect();
        if !rules::admitted(&ceilings, &want) {
            return Err(VfsError::NotAuthorized {
                path: spec.path,
                source_key: key,
                mode: spec.mode.access().as_str(),
            });
        }
        if spec.source.local_only() && spec.version.is_some() {
            return Err(VfsError::LocalOnly(spec.path));
        }
        rules::mountable(&self.paths(), &spec.path).map_err(|reason| VfsError::Refused {
            path: spec.path.clone(),
            reason,
        })?;
        let at = self.position(&spec.path).unwrap_err();
        self.mounts.insert(
            at,
            Mount {
                path: spec.path,
                source: spec.source,
                version: spec.version,
                mode: spec.mode,
                owner: self.owner.clone(),
                live_at: None,
                exclusions: spec.exclusions,
            },
        );
        Ok(&self.mounts[at])
    }

    /// Removes the mount at `path`. A live copy it had is orphaned: with
    /// the mount gone, nothing it writes can be published.
    pub fn unmount(&mut self, path: &str) -> Result<Mount> {
        match self.position(path) {
            Ok(i) => Ok(self.mounts.remove(i)),
            Err(_) => Err(VfsError::NoMount(path.to_owned())),
        }
    }

    /// The filter a snapshot or sync of the mount at `path` uses: its
    /// exclusions, plus every mount nested beneath it.
    pub fn filter(&self, path: &str) -> Result<Filter> {
        let mount = self
            .get(path)
            .ok_or_else(|| VfsError::NoMount(path.to_owned()))?;
        Ok(Filter {
            exclusions: mount.exclusions,
            nested: rules::nested(&self.paths(), path)
                .into_iter()
                .map(str::to_owned)
                .collect(),
        })
    }

    /// Makes `live` the mount's live copy (`INV-VFS-2`). The previous one,
    /// wherever it is, is fenced off.
    pub fn claim(&mut self, path: &str, live: LiveAt) -> Result<&Mount> {
        let mount = self.get_mut(path)?;
        if mount.source.local_only() {
            return Err(VfsError::LocalOnly(path.to_owned()));
        }
        let current = mount.live_at.as_ref().map(LiveAt::as_live);
        rules::claim(mount.mode.access(), current, live.as_live()).map_err(|reason| {
            VfsError::Claim {
                path: path.to_owned(),
                reason,
            }
        })?;
        mount.live_at = Some(live);
        Ok(mount)
    }

    /// Clears the live copy when `writer` is it; a superseded copy cannot
    /// release its successor. Returns whether it was released.
    pub fn release(&mut self, path: &str, writer: &LiveAt) -> Result<bool> {
        let mount = self.get_mut(path)?;
        let ok = rules::releasable(
            mount.live_at.as_ref().map(LiveAt::as_live),
            writer.as_live(),
        );
        if ok {
            mount.live_at = None;
        }
        Ok(ok)
    }

    /// Checks that `writer`, having read `base`, may publish to the mount
    /// at `path` (`INV-VFS-3`).
    pub fn check_write(&self, path: &str, writer: &LiveAt, base: Option<&VersionId>) -> Result<()> {
        let mount = self
            .get(path)
            .ok_or_else(|| VfsError::NoMount(path.to_owned()))?;
        if mount.source.local_only() {
            return Err(VfsError::LocalOnly(path.to_owned()));
        }
        rules::check_write(
            mount.mode.access(),
            mount.live_at.as_ref().map(LiveAt::as_live),
            mount.version.as_ref().map(VersionId::as_str),
            writer.as_live(),
            base.map(VersionId::as_str),
        )
        .map_err(|reason| VfsError::Fenced {
            path: path.to_owned(),
            reason,
        })
    }

    /// Publishes `version` as the mount's current version, fenced: refused
    /// unless `writer` is the live copy and `base` is still current.
    pub fn commit(
        &mut self,
        path: &str,
        writer: &LiveAt,
        base: Option<&VersionId>,
        version: VersionId,
    ) -> Result<&Mount> {
        self.check_write(path, writer, base)?;
        let mount = self.get_mut(path)?;
        mount.version = Some(version);
        Ok(mount)
    }

    /// Adds a mount at `to` on the same source and version as the mount at
    /// `from`, with no live copy: zero-copy, since a version is immutable.
    pub fn fork(
        &mut self,
        from: &str,
        to: &str,
        mode: MountMode,
        ceilings: &[MountCeiling],
    ) -> Result<&Mount> {
        let source = self
            .get(from)
            .ok_or_else(|| VfsError::NoMount(from.to_owned()))?;
        if source.source.local_only() {
            return Err(VfsError::LocalOnly(from.to_owned()));
        }
        let spec = MountSpec {
            path: to.to_owned(),
            source: source.source.clone(),
            version: source.version.clone(),
            mode,
            exclusions: source.exclusions,
        };
        self.mount(spec, ceilings)
    }

    /// The table as restored from a checkpoint, or inherited by a forked
    /// session `owner`: same mounts and versions, no live copies
    /// (`INV-VFS-4`). Each writable mount must be claimed again under a new
    /// epoch before anything publishes.
    pub fn restored(&self, owner: impl Into<String>) -> MountTable {
        let owner = owner.into();
        MountTable {
            mounts: self
                .mounts
                .iter()
                .map(|m| Mount {
                    owner: owner.clone(),
                    live_at: rules::restored(m.live_at.as_ref().map(LiveAt::as_live)).map(|l| {
                        LiveAt {
                            location: l.location.to_owned(),
                            epoch: l.epoch,
                        }
                    }),
                    ..m.clone()
                })
                .collect(),
            owner,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ceilings() -> Vec<MountCeiling> {
        vec![
            MountCeiling {
                path: "/work".into(),
                source: "repo:*".into(),
                mode: MountMode::Rw,
            },
            MountCeiling {
                path: "/".into(),
                source: "cache:*".into(),
                mode: MountMode::Rw,
            },
        ]
    }

    fn repo(path: &str) -> MountSpec {
        MountSpec {
            path: path.into(),
            source: MountSource::Repo { name: "app".into() },
            version: None,
            mode: MountMode::Rw,
            exclusions: Exclusions::Workspace,
        }
    }

    fn live(location: &str, epoch: u64) -> LiveAt {
        LiveAt {
            location: location.into(),
            epoch,
        }
    }

    fn version(c: char) -> VersionId {
        VersionId::parse(&c.to_string().repeat(64)).unwrap()
    }

    #[test]
    fn mounts_stay_within_ceilings_and_sorted() {
        let mut table = MountTable::new("s1");
        table.mount(repo("/work/b"), &ceilings()).unwrap();
        table.mount(repo("/work/a"), &ceilings()).unwrap();
        assert!(matches!(
            table.mount(repo("/etc"), &ceilings()),
            Err(VfsError::NotAuthorized { .. })
        ));
        assert!(matches!(
            table.mount(repo("/work/a"), &ceilings()),
            Err(VfsError::Refused { .. })
        ));
        let paths: Vec<_> = table.mounts.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(paths, ["/work/a", "/work/b"]);
        assert_eq!(table.get("/work/a").unwrap().owner, "s1");
    }

    #[test]
    fn a_cache_nested_in_a_repo_is_filtered_out_and_never_claimed() {
        let mut table = MountTable::new("s1");
        table.mount(repo("/work/app"), &ceilings()).unwrap();
        table
            .mount(
                MountSpec {
                    path: "/work/app/target".into(),
                    source: MountSource::Cache {
                        name: "target".into(),
                    },
                    version: None,
                    mode: MountMode::Rw,
                    exclusions: Exclusions::None,
                },
                &ceilings(),
            )
            .unwrap();
        assert_eq!(table.filter("/work/app").unwrap().nested, vec!["target"]);
        assert!(matches!(
            table.claim("/work/app/target", live("vm", 1)),
            Err(VfsError::LocalOnly(_))
        ));
    }

    #[test]
    fn only_the_newest_live_copy_commits_and_a_restore_fences_it() {
        let mut table = MountTable::new("s1");
        table.mount(repo("/work/app"), &ceilings()).unwrap();
        let old = live("vm-a", 5);
        table.claim("/work/app", old.clone()).unwrap();
        table.commit("/work/app", &old, None, version('a')).unwrap();
        // A new VM takes over; the old one's late snapshot is refused.
        let new = live("vm-b", 9);
        table.claim("/work/app", new.clone()).unwrap();
        let late = table.commit("/work/app", &old, Some(&version('a')), version('b'));
        assert!(matches!(late, Err(VfsError::Fenced { .. })));
        assert!(!table.release("/work/app", &old).unwrap());
        // A stale epoch cannot take the mount back.
        assert!(matches!(
            table.claim("/work/app", live("vm-a", 6)),
            Err(VfsError::Claim { .. })
        ));
        // A writer on a stale base is refused even at the live copy.
        assert!(matches!(
            table.commit("/work/app", &new, None, version('c')),
            Err(VfsError::Fenced { .. })
        ));
        table
            .commit("/work/app", &new, Some(&version('a')), version('c'))
            .unwrap();
        let restored = table.restored("s2");
        assert_eq!(restored.owner, "s2");
        let mount = restored.get("/work/app").unwrap();
        assert_eq!(mount.version, Some(version('c')));
        assert!(mount.live_at.is_none());
        let json = serde_json::to_string(&restored).unwrap();
        assert_eq!(serde_json::from_str::<MountTable>(&json).unwrap(), restored);
    }

    #[test]
    fn a_fork_shares_the_version_without_a_live_copy() {
        let mut table = MountTable::new("s1");
        table
            .mount(
                MountSpec {
                    version: Some(version('a')),
                    ..repo("/work/app")
                },
                &ceilings(),
            )
            .unwrap();
        table.claim("/work/app", live("vm", 1)).unwrap();
        let fork = table
            .fork("/work/app", "/work/app-review", MountMode::Ro, &ceilings())
            .unwrap();
        assert_eq!(fork.version, Some(version('a')));
        assert_eq!(fork.mode, MountMode::Ro);
        assert!(fork.live_at.is_none());
    }
}
