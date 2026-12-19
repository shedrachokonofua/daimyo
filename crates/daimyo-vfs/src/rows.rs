//! Conversions between a [`MountTable`] and the rows `daimyo_store::vfs`
//! persists, so a table can move between a checkpoint value and Postgres.

use daimyo_store::vfs::{MountRow, NewVersion};

use crate::error::{Result, VfsError};
use crate::filter::Exclusions;
use crate::mount::{LiveAt, Mount, MountMode, MountSource, MountTable};
use crate::version::{VersionId, VersionRecord};

fn invalid(what: &str, value: &str) -> VfsError {
    VfsError::Db(daimyo_store::StoreError::InvalidValue {
        entity: if what == "source" {
            "vfs mount source"
        } else if what == "mode" {
            "vfs mount mode"
        } else if what == "exclusions" {
            "vfs mount exclusions"
        } else {
            "vfs version"
        },
        value: value.to_owned(),
    })
}

/// The row of `mount` in `org`.
pub fn mount_row(org: &str, mount: &Mount) -> MountRow {
    MountRow {
        org_id: org.to_owned(),
        session_id: mount.owner.clone(),
        path: mount.path.clone(),
        source_kind: mount.source.kind().to_owned(),
        source_name: mount.source.name().map(str::to_owned),
        version: mount.version.as_ref().map(|v| v.as_str().to_owned()),
        mode: mount.mode.access().as_str().to_owned(),
        exclusions: mount.exclusions.as_str().to_owned(),
        live_at: mount.live_at.as_ref().map(|l| l.location.clone()),
        live_epoch: mount
            .live_at
            .as_ref()
            .map(|l| i64::try_from(l.epoch).unwrap_or(i64::MAX)),
    }
}

/// The mount a row stores.
pub fn mount_from_row(row: &MountRow) -> Result<Mount> {
    let source = MountSource::from_parts(&row.source_kind, row.source_name.as_deref())
        .ok_or_else(|| invalid("source", &row.source_kind))?;
    let mode = daimyo_kernel::vfs::Access::parse(&row.mode)
        .map(MountMode::from_access)
        .ok_or_else(|| invalid("mode", &row.mode))?;
    let exclusions =
        Exclusions::parse(&row.exclusions).ok_or_else(|| invalid("exclusions", &row.exclusions))?;
    let version = row
        .version
        .as_deref()
        .map(|v| VersionId::parse(v).ok_or_else(|| invalid("version", v)))
        .transpose()?;
    let live_at = match (&row.live_at, row.live_epoch) {
        (Some(location), Some(epoch)) => Some(LiveAt {
            location: location.clone(),
            epoch: u64::try_from(epoch).map_err(|_| invalid("version", &epoch.to_string()))?,
        }),
        _ => None,
    };
    Ok(Mount {
        path: row.path.clone(),
        source,
        version,
        mode,
        owner: row.session_id.clone(),
        live_at,
        exclusions,
    })
}

/// The rows of a table in `org`.
pub fn table_rows(org: &str, table: &MountTable) -> Vec<MountRow> {
    table.mounts.iter().map(|m| mount_row(org, m)).collect()
}

/// The table of `owner` stored as `rows`.
pub fn table_from_rows(owner: &str, rows: &[MountRow]) -> Result<MountTable> {
    let mut mounts = rows
        .iter()
        .map(mount_from_row)
        .collect::<Result<Vec<_>>>()?;
    mounts.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(MountTable {
        owner: owner.to_owned(),
        mounts,
    })
}

/// The `vfs_versions` row of a version record made by `session`.
pub fn new_version<'a>(
    org: &'a str,
    id: &'a VersionId,
    record: &'a VersionRecord,
    backend: &'a str,
    session: &'a str,
) -> NewVersion<'a> {
    NewVersion {
        org_id: org,
        id: id.as_str(),
        parent: record.parent.as_ref().map(VersionId::as_str),
        backend,
        file_count: i64::try_from(record.files.len()).unwrap_or(i64::MAX),
        total_bytes: i64::try_from(record.total_bytes()).unwrap_or(i64::MAX),
        created_by: session,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_round_trips_through_rows() {
        let v = VersionId::parse(&"a".repeat(64)).unwrap();
        let table = MountTable {
            owner: "s1".into(),
            mounts: vec![
                Mount {
                    path: "/nix".into(),
                    source: MountSource::Cache { name: "nix".into() },
                    version: None,
                    mode: MountMode::Rw,
                    owner: "s1".into(),
                    live_at: None,
                    exclusions: Exclusions::None,
                },
                Mount {
                    path: "/work/app".into(),
                    source: MountSource::Repo { name: "app".into() },
                    version: Some(v),
                    mode: MountMode::Rw,
                    owner: "s1".into(),
                    live_at: Some(LiveAt {
                        location: "vm".into(),
                        epoch: 42,
                    }),
                    exclusions: Exclusions::Workspace,
                },
                Mount {
                    path: "/work/tmp".into(),
                    source: MountSource::Scratch,
                    version: None,
                    mode: MountMode::Rw,
                    owner: "s1".into(),
                    live_at: None,
                    exclusions: Exclusions::Workspace,
                },
            ],
        };
        let rows = table_rows("org", &table);
        assert_eq!(rows[2].source_name, None);
        assert_eq!(rows[1].live_epoch, Some(42));
        assert_eq!(table_from_rows("s1", &rows).unwrap(), table);
    }
}
