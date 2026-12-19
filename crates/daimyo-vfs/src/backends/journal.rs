//! The `journal` backend: versions over the org bucket's journal state
//! archives (§8.7).
//!
//! A version's bytes are exactly the sidecar journal's state format: a
//! [`Chain`] of zstd-compressed tars, a base and increments, each increment
//! carrying the paths it deleted on its [`StateObject`] entry. Nothing new
//! is invented for blobs:
//!
//! - archives are stored at `<prefix>objects/<sha256>.tar.zst`, keyed by the
//!   SHA-256 the [`StateObject`] already records, so the key is the content
//!   address, an archive is never rewritten, and two snapshots that pack
//!   the same bytes share one object;
//! - a version record (chain + file index) is stored at
//!   `<prefix>versions/<id>.json.zst`, where `id` is the SHA-256 of its
//!   JSON;
//! - chain keys are absolute, so a version derived from another names the
//!   parent's archives without copying them, a fork names the same version,
//!   and [`JournalBackend::import_journal`] turns a session journal's
//!   current chain into a version that reuses its objects in place;
//! - [`VersionRecord::journal_manifest`] hands any version to the existing
//!   `restore-journal` init container unchanged.
//!
//! A snapshot uploads one increment holding only the files whose content,
//! mode or link target changed (content-compared, not mtime), so unchanged
//! files, `.git` objects included, are stored once per chain. After
//! [`COMPACT_AFTER`] increments the next snapshot writes a fresh base, which
//! bounds what a materialization downloads.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use daimyo_archive::ObjectStores;
use daimyo_archive::journal::{COMPACT_AFTER, Chain, Manifest, StateObject};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

use crate::backend::{BackendProfile, Features, Snapshot, SyncReport, WorkspaceBackend};
use crate::error::{Result, VfsError};
use crate::filter::Filter;
use crate::tarball::{TarFile, TarWriter, read_tar};
use crate::target::MaterializationTarget;
use crate::version::{
    Diff, FileIndex, FileKind, IndexEntry, RECORD_FORMAT, VersionId, VersionRecord, diff_indexes,
    diff_metas, sha256_hex,
};

/// The default key prefix of the backend in an org bucket.
pub const DEFAULT_PREFIX: &str = "vfs/";

/// Version records kept in memory before the cache is cleared.
const RECORD_CACHE: usize = 256;

/// zstd level of the archives (the sidecar journal's).
const ZSTD_LEVEL: i32 = 3;

/// Versions over journal state archives in one bucket.
pub struct JournalBackend {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    records: Mutex<HashMap<VersionId, Arc<VersionRecord>>>,
}

impl JournalBackend {
    /// A backend over `store`, keeping its objects under `prefix` (which
    /// ends in `/`, or is empty).
    pub fn new(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> JournalBackend {
        JournalBackend {
            store,
            prefix: prefix.into(),
            records: Mutex::new(HashMap::new()),
        }
    }

    /// A backend in an org bucket, through the shared S3 client cache, at
    /// [`DEFAULT_PREFIX`].
    pub fn for_org_bucket(stores: &ObjectStores, bucket: &str) -> Result<JournalBackend> {
        let store: Arc<dyn ObjectStore> = stores
            .for_bucket(bucket)
            .map_err(|e| VfsError::io("opening the org bucket", std::io::Error::other(e)))?;
        Ok(JournalBackend::new(store, DEFAULT_PREFIX))
    }

    /// The key of the archive whose bytes hash to `sha256`.
    pub fn object_key(&self, sha256: &str) -> String {
        format!("{}objects/{sha256}.tar.zst", self.prefix)
    }

    /// The key of a version record.
    pub fn record_key(&self, id: &VersionId) -> String {
        format!("{}versions/{id}.json.zst", self.prefix)
    }

    /// A version whose chain is the current restore chain of a session or
    /// task journal: the journal's archives are named in place, not copied
    /// (each is read once to build the file index). `None` when the journal
    /// has no state yet.
    pub async fn import_journal(&self, manifest: &Manifest) -> Result<Option<VersionId>> {
        let Some(chain) = manifest.restore_chain() else {
            return Ok(None);
        };
        let mut files = FileIndex::new();
        for object in std::iter::once(&chain.base).chain(chain.increments.iter()) {
            let bytes = self.load_object(object).await?;
            for file in read_tar(decoder(&bytes, &object.key)?, |_| true)? {
                files.insert(
                    file.path,
                    IndexEntry {
                        meta: file.meta,
                        object: object.key.clone(),
                    },
                );
            }
            for deleted in &object.deleted {
                let below = format!("{}/", deleted.trim_end_matches('/'));
                files.retain(|path, _| path != deleted && !path.starts_with(&below));
            }
        }
        let record = VersionRecord {
            format: RECORD_FORMAT,
            parent: None,
            chain: chain.clone(),
            files,
        };
        Ok(Some(self.put_record(record).await?.0))
    }

    async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        match self.store.get(&Path::from(key)).await {
            Ok(got) => Ok(Some(got.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Stores `bytes` at `key` unless an object is already there; returns
    /// the bytes uploaded. Only used for content-addressed keys, where an
    /// existing object holds the same bytes.
    async fn put_if_absent(&self, key: &str, bytes: Vec<u8>) -> Result<u64> {
        let path = Path::from(key);
        match self.store.head(&path).await {
            Ok(_) => return Ok(0),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e.into()),
        }
        let len = bytes.len() as u64;
        self.store.put(&path, Bytes::from(bytes).into()).await?;
        Ok(len)
    }

    /// One archive's bytes, checked against the size and SHA-256 its chain
    /// entry records.
    async fn load_object(&self, object: &StateObject) -> Result<Bytes> {
        let bytes = self
            .get(&object.key)
            .await?
            .ok_or_else(|| VfsError::Corrupt {
                key: object.key.clone(),
                detail: "missing".into(),
            })?;
        let digest = sha256_hex(&bytes);
        if digest != object.sha256 || bytes.len() as u64 != object.bytes {
            return Err(VfsError::Corrupt {
                key: object.key.clone(),
                detail: format!(
                    "hashed to {digest} ({} bytes); the chain says {} ({} bytes)",
                    bytes.len(),
                    object.sha256,
                    object.bytes
                ),
            });
        }
        Ok(bytes)
    }

    async fn put_record(&self, record: VersionRecord) -> Result<(VersionId, u64)> {
        let (json, id) = record.encode()?;
        let compressed = zstd::encode_all(json.as_slice(), ZSTD_LEVEL)
            .map_err(|e| VfsError::io("compressing a version record", e))?;
        let uploaded = self
            .put_if_absent(&self.record_key(&id), compressed)
            .await?;
        self.cache(id.clone(), Arc::new(record));
        Ok((id, uploaded))
    }

    fn cache(&self, id: VersionId, record: Arc<VersionRecord>) {
        let mut records = self
            .records
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if records.len() >= RECORD_CACHE {
            records.clear();
        }
        records.insert(id, record);
    }

    async fn record_or_empty(
        &self,
        version: Option<&VersionId>,
    ) -> Result<Option<Arc<VersionRecord>>> {
        match version {
            Some(id) => Ok(Some(self.record(id).await?)),
            None => Ok(None),
        }
    }

    /// Packs `files` into one archive and stores it; returns its chain
    /// entry and the bytes uploaded.
    async fn store_archive(
        &self,
        files: &[TarFile],
        deleted: Vec<String>,
    ) -> Result<(StateObject, u64)> {
        let mut writer = TarWriter::new();
        for file in files {
            writer.append(file)?;
        }
        let tar = writer.finish()?;
        let compressed = zstd::encode_all(tar.as_slice(), ZSTD_LEVEL)
            .map_err(|e| VfsError::io("compressing an archive", e))?;
        let sha256 = sha256_hex(&compressed);
        let key = self.object_key(&sha256);
        let bytes = compressed.len() as u64;
        let uploaded = self.put_if_absent(&key, compressed).await?;
        Ok((
            StateObject {
                key,
                bytes,
                sha256,
                turn: None,
                deleted,
            },
            uploaded,
        ))
    }
}

fn decoder<'a>(bytes: &'a [u8], key: &str) -> Result<impl std::io::Read + 'a> {
    zstd::stream::read::Decoder::new(bytes).map_err(|e| VfsError::Corrupt {
        key: key.to_owned(),
        detail: format!("not zstd: {e}"),
    })
}

/// Whether two paths nest (one is a `/`-segment ancestor of the other).
fn nests(a: &str, b: &str) -> bool {
    let under = |x: &str, y: &str| x.strip_prefix(y).is_some_and(|rest| rest.starts_with('/'));
    under(a, b) || under(b, a)
}

/// The chain entries holding `record`'s archives, by key.
fn objects_of(record: &VersionRecord) -> HashMap<&str, &StateObject> {
    std::iter::once(&record.chain.base)
        .chain(record.chain.increments.iter())
        .map(|object| (object.key.as_str(), object))
        .collect()
}

#[async_trait]
impl WorkspaceBackend for JournalBackend {
    fn profile(&self) -> BackendProfile {
        BackendProfile {
            name: "journal",
            features: Features {
                snapshots: true,
                branching: true,
                incremental_sync: true,
                lazy_reads: false,
                native_mounting: false,
            },
        }
    }

    async fn snapshot(
        &self,
        base: Option<&VersionId>,
        source: &dyn MaterializationTarget,
        filter: &Filter,
    ) -> Result<Snapshot> {
        let base_record = self.record_or_empty(base).await?;
        let empty = FileIndex::new();
        let base_files = base_record.as_ref().map_or(&empty, |r| &r.files);
        let tree = source.scan(filter).await?;
        let scanned = diff_metas(base_files.iter().map(|(p, e)| (p, &e.meta)), tree.iter());
        if let Some(base) = base
            && scanned.is_empty()
        {
            return Ok(Snapshot {
                version: base.clone(),
                diff: scanned,
                uploaded_bytes: 0,
            });
        }
        // A fresh base when there is nothing to build on or the chain is
        // long enough to compact; otherwise an increment of what changed.
        let full = base_record
            .as_ref()
            .is_none_or(|r| r.chain.increments.len() >= COMPACT_AFTER);
        let mut wanted: Vec<String> = if full {
            tree.keys().cloned().collect()
        } else {
            scanned
                .added
                .iter()
                .chain(&scanned.modified)
                .cloned()
                .collect()
        };
        // Sorted, so equal content packs to equal bytes and one key.
        wanted.sort_unstable();
        // The archive is built from what the source returns now, and the
        // index from the same bytes, so a file edited between the scan and
        // the read is recorded as archived, never as scanned.
        let wanted_set: BTreeSet<&str> = wanted.iter().map(String::as_str).collect();
        let read = source.read(wanted.clone()).await?;
        let files: Vec<TarFile> = read_tar(read.as_slice(), |p| wanted_set.contains(p))?;
        let read_paths: BTreeSet<&str> = files.iter().map(|f| f.path.as_str()).collect();

        let mut uploaded = 0;
        let mut index;
        let chain;
        if full {
            let (object, up) = self.store_archive(&files, Vec::new()).await?;
            uploaded += up;
            index = FileIndex::new();
            for file in &files {
                index.insert(
                    file.path.clone(),
                    IndexEntry {
                        meta: file.meta.clone(),
                        object: object.key.clone(),
                    },
                );
            }
            chain = Chain {
                generation: base_record
                    .as_ref()
                    .map_or(1, |r| r.chain.generation.saturating_add(1)),
                base: object,
                increments: Vec::new(),
            };
        } else {
            let record = base_record.as_ref().expect("an increment has a base");
            index = record.files.clone();
            // Deleted: gone at the scan, or gone by the read.
            let mut deleted: Vec<String> =
                scanned
                    .removed
                    .iter()
                    .chain(wanted.iter().filter(|p| {
                        !read_paths.contains(p.as_str()) && record.files.contains_key(*p)
                    }))
                    .cloned()
                    .collect();
            deleted.sort_unstable();
            deleted.dedup();
            for path in &deleted {
                index.remove(path);
            }
            let mut increments = record.chain.increments.clone();
            // A replay extracts an increment before applying its deletions,
            // so a deletion nesting with a written path (`a` became `a/b`,
            // or the reverse) goes first, in an archive of its own.
            let split = deleted
                .iter()
                .any(|d| files.iter().any(|f| nests(d, &f.path)));
            if split && !files.is_empty() {
                let (object, up) = self
                    .store_archive(&[], std::mem::take(&mut deleted))
                    .await?;
                uploaded += up;
                increments.push(object);
            }
            let (object, up) = self.store_archive(&files, deleted).await?;
            uploaded += up;
            for file in &files {
                index.insert(
                    file.path.clone(),
                    IndexEntry {
                        meta: file.meta.clone(),
                        object: object.key.clone(),
                    },
                );
            }
            increments.push(object);
            chain = Chain {
                generation: record.chain.generation,
                base: record.chain.base.clone(),
                increments,
            };
        }
        let diff = diff_indexes(base_files, &index);
        let record = VersionRecord {
            format: RECORD_FORMAT,
            parent: base.cloned(),
            chain,
            files: index,
        };
        let (version, up) = self.put_record(record).await?;
        Ok(Snapshot {
            version,
            diff,
            uploaded_bytes: uploaded + up,
        })
    }

    async fn sync(
        &self,
        target: &dyn MaterializationTarget,
        version: Option<&VersionId>,
        filter: &Filter,
    ) -> Result<SyncReport> {
        let record = self.record_or_empty(version).await?;
        let empty = FileIndex::new();
        let files = record.as_ref().map_or(&empty, |r| &r.files);
        let tree = target.scan(filter).await?;
        let mut report = SyncReport::default();
        let mut by_object: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for (path, entry) in files {
            if !filter.covers_file(path) {
                continue;
            }
            if tree.get(path) == Some(&entry.meta) {
                report.unchanged += 1;
            } else {
                by_object
                    .entry(entry.object.as_str())
                    .or_default()
                    .insert(path);
            }
        }
        report.removed = tree
            .keys()
            .filter(|path| !files.contains_key(*path))
            .cloned()
            .collect();
        if !report.removed.is_empty() {
            target.remove(report.removed.clone()).await?;
        }
        let Some(record) = record.as_ref() else {
            return Ok(report);
        };
        let objects = objects_of(record);
        for (key, paths) in by_object {
            let object = objects.get(key).ok_or_else(|| VfsError::Corrupt {
                key: key.to_owned(),
                detail: "an index entry names an archive outside the chain".into(),
            })?;
            let bytes = self.load_object(object).await?;
            report.downloaded_bytes += bytes.len() as u64;
            let mut writer = TarWriter::new();
            let mut found = 0;
            for file in read_tar(decoder(&bytes, key)?, |p| paths.contains(p))? {
                if files.get(&file.path).map(|e| &e.meta) != Some(&file.meta) {
                    return Err(VfsError::Corrupt {
                        key: key.to_owned(),
                        detail: format!("{} does not match the version index", file.path),
                    });
                }
                writer.append(&file)?;
                report.written.push(file.path);
                found += 1;
            }
            if found != paths.len() {
                return Err(VfsError::Corrupt {
                    key: key.to_owned(),
                    detail: "the archive lacks files the version index places in it".into(),
                });
            }
            target.write(writer.finish()?).await?;
        }
        report.written.sort_unstable();
        Ok(report)
    }

    async fn record(&self, version: &VersionId) -> Result<Arc<VersionRecord>> {
        if let Some(found) = self
            .records
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(version)
        {
            return Ok(Arc::clone(found));
        }
        let key = self.record_key(version);
        let compressed = self
            .get(&key)
            .await?
            .ok_or_else(|| VfsError::VersionNotFound(version.clone()))?;
        let json = zstd::decode_all(&compressed[..]).map_err(|e| VfsError::Corrupt {
            key: key.clone(),
            detail: format!("not zstd: {e}"),
        })?;
        if sha256_hex(&json) != version.as_str() {
            return Err(VfsError::Corrupt {
                key,
                detail: "the record does not hash to its id".into(),
            });
        }
        let record: Arc<VersionRecord> = Arc::new(serde_json::from_slice(&json)?);
        self.cache(version.clone(), Arc::clone(&record));
        Ok(record)
    }

    async fn diff(&self, a: Option<&VersionId>, b: Option<&VersionId>) -> Result<Diff> {
        let empty = FileIndex::new();
        let a = self.record_or_empty(a).await?;
        let b = self.record_or_empty(b).await?;
        Ok(diff_indexes(
            a.as_ref().map_or(&empty, |r| &r.files),
            b.as_ref().map_or(&empty, |r| &r.files),
        ))
    }

    async fn read_file(&self, version: &VersionId, path: &str) -> Result<Option<Vec<u8>>> {
        let record = self.record(version).await?;
        let Some(entry) = record.files.get(path) else {
            return Ok(None);
        };
        if entry.meta.kind != FileKind::File {
            return Ok(None);
        }
        let objects = objects_of(&record);
        let object = objects
            .get(entry.object.as_str())
            .ok_or_else(|| VfsError::Corrupt {
                key: entry.object.clone(),
                detail: "an index entry names an archive outside the chain".into(),
            })?;
        let bytes = self.load_object(object).await?;
        let found = read_tar(decoder(&bytes, &entry.object)?, |p| p == path)?;
        match found.into_iter().next() {
            Some(file) if file.meta == entry.meta => Ok(Some(file.body)),
            _ => Err(VfsError::Corrupt {
                key: entry.object.clone(),
                detail: format!("{path} does not match the version index"),
            }),
        }
    }
}
