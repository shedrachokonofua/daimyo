//! Versions: immutable, content-addressed workspace states.
//!
//! A version record names a journal state [`Chain`] (the same base and
//! increment archives the sidecar journal writes, §8.7) plus a per-file
//! index of what that chain restores to. The version id is the SHA-256 of
//! the record's canonical JSON, so equal records are one version and a
//! record read back is checked against its own id.

use std::collections::BTreeMap;
use std::fmt;

use daimyo_archive::journal::{Chain, MANIFEST_VERSION, Manifest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// A version id: the lowercase hex SHA-256 of a [`VersionRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VersionId(String);

impl VersionId {
    /// Parses a 64-character lowercase hex id; `None` otherwise.
    pub fn parse(s: &str) -> Option<VersionId> {
        (s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        .then(|| VersionId(s.to_owned()))
    }

    /// The id as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for VersionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether an index entry is a regular file or a symbolic link.
///
/// Directories are implied by the files beneath them; an empty directory
/// is not part of a version (as in Git).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileKind {
    /// A regular file.
    File,
    /// A symbolic link; its target is the entry's `link`.
    Symlink,
}

/// What a workspace file is, independent of where its bytes are stored.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileMeta {
    /// File or symlink.
    pub kind: FileKind,
    /// Size in bytes (0 for a symlink).
    pub size: u64,
    /// Lowercase hex SHA-256 of the content (of the link target for a
    /// symlink).
    pub sha256: String,
    /// Whether any execute bit is set (files only).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub executable: bool,
    /// The link target of a symlink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
}

impl FileMeta {
    /// The meta of a regular file with `bytes`.
    pub fn file(bytes: &[u8], executable: bool) -> FileMeta {
        FileMeta {
            kind: FileKind::File,
            size: bytes.len() as u64,
            sha256: sha256_hex(bytes),
            executable,
            link: None,
        }
    }

    /// The meta of a symlink to `target`.
    pub fn symlink(target: &str) -> FileMeta {
        FileMeta {
            kind: FileKind::Symlink,
            size: 0,
            sha256: sha256_hex(target.as_bytes()),
            executable: false,
            link: Some(target.to_owned()),
        }
    }
}

/// One file of a version: its meta and the chain archive that holds its
/// current bytes (the newest archive of the chain carrying the path), so a
/// sync downloads only the archives holding what changed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexEntry {
    /// The file.
    #[serde(flatten)]
    pub meta: FileMeta,
    /// Object key of the archive holding this content.
    pub object: String,
}

/// Every file of a version by workspace-relative path.
pub type FileIndex = BTreeMap<String, IndexEntry>;

/// The record of one version, stored as `<prefix>versions/<id>.json.zst`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionRecord {
    /// Record format; [`RECORD_FORMAT`].
    pub format: u32,
    /// The version this one was snapshotted on top of, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<VersionId>,
    /// The journal state chain that restores this version: replaying it
    /// (base, then each increment and its deletions) yields exactly
    /// `files`.
    pub chain: Chain,
    /// The files the chain restores to.
    pub files: FileIndex,
}

/// The version record format this code writes and reads.
pub const RECORD_FORMAT: u32 = 1;

impl VersionRecord {
    /// The record's canonical bytes (struct fields in declaration order,
    /// maps sorted) and its id.
    pub fn encode(&self) -> serde_json::Result<(Vec<u8>, VersionId)> {
        let bytes = serde_json::to_vec(self)?;
        let id = VersionId(sha256_hex(&bytes));
        Ok((bytes, id))
    }

    /// Total bytes of the files.
    pub fn total_bytes(&self) -> u64 {
        self.files
            .values()
            .map(|entry| entry.meta.size)
            .fold(0, u64::saturating_add)
    }

    /// A journal manifest whose restore chain is this version's, so the
    /// sidecar's existing `restore-journal` init container can materialize
    /// the version into a pod unchanged (§8.7).
    pub fn journal_manifest(&self) -> Manifest {
        Manifest {
            version: MANIFEST_VERSION,
            last_sequence: 0,
            open_calls: None,
            segments: Vec::new(),
            chains: vec![self.chain.clone()],
            updated: daimyo_archive::journal::now_rfc3339(),
        }
    }
}

/// How two versions differ, by path.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Diff {
    /// Paths only in the newer version.
    pub added: Vec<String>,
    /// Paths in both whose content, kind, mode or link target differ.
    pub modified: Vec<String>,
    /// Paths only in the older version.
    pub removed: Vec<String>,
}

impl Diff {
    /// Whether the versions hold the same files.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.modified.is_empty() && self.removed.is_empty()
    }
}

/// The diff from file set `a` to file set `b`, comparing [`FileMeta`] only
/// (where the bytes are stored does not matter). Paths are sorted.
pub fn diff_metas<'a, A, B>(a: A, b: B) -> Diff
where
    A: IntoIterator<Item = (&'a String, &'a FileMeta)>,
    B: IntoIterator<Item = (&'a String, &'a FileMeta)>,
{
    let a: BTreeMap<&String, &FileMeta> = a.into_iter().collect();
    let b: BTreeMap<&String, &FileMeta> = b.into_iter().collect();
    let mut diff = Diff::default();
    for (path, meta) in &b {
        match a.get(path) {
            None => diff.added.push((*path).clone()),
            Some(old) if old != meta => diff.modified.push((*path).clone()),
            Some(_) => {}
        }
    }
    diff.removed = a
        .keys()
        .filter(|path| !b.contains_key(*path))
        .map(|path| (*path).clone())
        .collect();
    diff
}

/// The diff between two indexes.
pub fn diff_indexes(a: &FileIndex, b: &FileIndex) -> Diff {
    diff_metas(
        a.iter().map(|(p, e)| (p, &e.meta)),
        b.iter().map(|(p, e)| (p, &e.meta)),
    )
}

/// Lowercase hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_archive::journal::StateObject;

    fn record(files: &[(&str, &str)]) -> VersionRecord {
        VersionRecord {
            format: RECORD_FORMAT,
            parent: None,
            chain: Chain {
                generation: 1,
                base: StateObject {
                    key: "vfs/objects/aa.tar.zst".into(),
                    bytes: 1,
                    sha256: "aa".into(),
                    turn: None,
                    deleted: Vec::new(),
                },
                increments: Vec::new(),
            },
            files: files
                .iter()
                .map(|(p, body)| {
                    (
                        (*p).to_owned(),
                        IndexEntry {
                            meta: FileMeta::file(body.as_bytes(), false),
                            object: "vfs/objects/aa.tar.zst".into(),
                        },
                    )
                })
                .collect(),
        }
    }

    #[test]
    fn equal_records_are_one_version_and_ids_parse() {
        let (bytes, a) = record(&[("a", "1"), ("b", "2")]).encode().unwrap();
        let (_, b) = record(&[("b", "2"), ("a", "1")]).encode().unwrap();
        assert_eq!(a, b);
        assert_eq!(VersionId::parse(a.as_str()), Some(a.clone()));
        assert_eq!(a.as_str(), sha256_hex(&bytes));
        assert!(VersionId::parse("ABC").is_none());
    }

    #[test]
    fn a_diff_sorts_adds_modifies_and_removes() {
        let a = record(&[("a", "1"), ("b", "2"), ("c", "3")]).files;
        let b = record(&[("a", "1"), ("b", "x"), ("d", "4")]).files;
        let diff = diff_indexes(&a, &b);
        assert_eq!(diff.added, vec!["d"]);
        assert_eq!(diff.modified, vec!["b"]);
        assert_eq!(diff.removed, vec!["c"]);
        assert!(diff_indexes(&a, &a).is_empty());
    }

    #[test]
    fn the_journal_manifest_restores_the_version_chain() {
        let rec = record(&[("a", "1")]);
        let manifest = rec.journal_manifest();
        assert_eq!(manifest.restore_chain(), Some(&rec.chain));
    }
}
