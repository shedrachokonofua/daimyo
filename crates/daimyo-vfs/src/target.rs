//! Materialization targets: where a version's files are written.
//!
//! [`MaterializationTarget`] is the whole contract a backend needs from a
//! place files live: scan it, write a tar into it, remove paths, read a tar
//! out of it. Every exchange is a plain tar so a remote target (a Kata VM
//! driven over `exec` with `tar -x` / `tar -c` and a hashing walker) can
//! implement it later without a new wire format. [`LocalDir`] is the local
//! directory target this slice ships.

use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use crate::error::{Result, VfsError};
use crate::filter::{Filter, clean_relative};
use crate::tarball::{TarFile, TarWriter, read_tar};
use crate::version::{FileKind, FileMeta};

/// The covered files of a target, by root-relative path.
pub type TargetTree = BTreeMap<String, FileMeta>;

/// A place a workspace version is materialized.
#[async_trait]
pub trait MaterializationTarget: Send + Sync {
    /// The target's identity: what a mount records as its `live_at`, and
    /// what a fenced write is checked against. Stable for the life of the
    /// materialization, unique among live ones (a VM id plus path, a host
    /// plus directory).
    fn location(&self) -> &str;

    /// Every regular file and symlink the filter covers, with its meta
    /// computed from its current bytes.
    async fn scan(&self, filter: &Filter) -> Result<TargetTree>;

    /// Writes every entry of a plain tar, replacing whatever is at each
    /// path (a directory in the way is removed). Writes are atomic per file.
    async fn write(&self, tar: Vec<u8>) -> Result<()>;

    /// Removes the files and links at `paths` (missing ones are ignored),
    /// then any directory those removals left empty.
    async fn remove(&self, paths: Vec<String>) -> Result<()>;

    /// A plain tar of the files and links at `paths` as they are now;
    /// missing paths are left out.
    async fn read(&self, paths: Vec<String>) -> Result<Vec<u8>>;
}

/// A local directory as a materialization target.
#[derive(Clone)]
pub struct LocalDir {
    inner: Arc<Inner>,
}

struct Inner {
    root: PathBuf,
    location: String,
    /// `(len, mtime, ctime, ino)` → SHA-256 of files already hashed, so a
    /// rescan reads only what changed since.
    hashes: Mutex<HashMap<String, (Fingerprint, String)>>,
}

type Fingerprint = (u64, i64, i64, i64, i64, u64);

fn fingerprint(meta: &std::fs::Metadata) -> Fingerprint {
    (
        meta.len(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ctime(),
        meta.ctime_nsec(),
        meta.ino(),
    )
}

/// How long after a file's last change its hash may be reused. The kernel
/// stamps files from a clock that advances in ticks, so a same-size rewrite
/// within one tick leaves the fingerprint unchanged.
const SETTLED_AFTER: Duration = Duration::from_secs(1);

/// Whether the file last changed long enough before `scan_start` that any
/// later write must alter its fingerprint.
fn settled(meta: &std::fs::Metadata, scan_start: SystemTime) -> bool {
    let (Ok(secs), Ok(nanos)) = (
        u64::try_from(meta.ctime()),
        u32::try_from(meta.ctime_nsec()),
    ) else {
        return false;
    };
    scan_start
        .duration_since(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos))
        .is_ok_and(|age| age >= SETTLED_AFTER)
}

impl LocalDir {
    /// A target rooted at `root` (created if missing), identified as
    /// `location`.
    pub fn new(root: impl Into<PathBuf>, location: impl Into<String>) -> Result<LocalDir> {
        let root = root.into();
        std::fs::create_dir_all(&root)
            .map_err(|e| VfsError::io(format!("creating {}", root.display()), e))?;
        Ok(LocalDir {
            inner: Arc::new(Inner {
                root,
                location: location.into(),
                hashes: Mutex::new(HashMap::new()),
            }),
        })
    }

    /// The root directory.
    pub fn root(&self) -> &Path {
        &self.inner.root
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| VfsError::io("joining a blocking task", std::io::Error::other(e)))?
}

#[async_trait]
impl MaterializationTarget for LocalDir {
    fn location(&self) -> &str {
        &self.inner.location
    }

    async fn scan(&self, filter: &Filter) -> Result<TargetTree> {
        let inner = Arc::clone(&self.inner);
        let filter = filter.clone();
        blocking(move || inner.scan(&filter)).await
    }

    async fn write(&self, tar: Vec<u8>) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        blocking(move || inner.write(&tar)).await
    }

    async fn remove(&self, paths: Vec<String>) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        blocking(move || inner.remove(&paths)).await
    }

    async fn read(&self, paths: Vec<String>) -> Result<Vec<u8>> {
        let inner = Arc::clone(&self.inner);
        blocking(move || inner.read(&paths)).await
    }
}

static TEMP_ID: AtomicU64 = AtomicU64::new(0);

impl Inner {
    fn scan(&self, filter: &Filter) -> Result<TargetTree> {
        let scan_start = SystemTime::now();
        let mut tree = TargetTree::new();
        let mut seen = HashMap::new();
        let mut pending = vec![(self.root.clone(), String::new())];
        while let Some((dir, rel)) = pending.pop() {
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && !rel.is_empty() => continue,
                Err(e) => return Err(VfsError::io(format!("listing {}", dir.display()), e)),
            };
            for entry in entries {
                let entry = entry.map_err(|e| VfsError::io("listing", e))?;
                let name = entry.file_name().to_string_lossy().into_owned();
                let child = if rel.is_empty() {
                    name
                } else {
                    format!("{rel}/{name}")
                };
                // Never follows links: a link is content, not a directory.
                let meta = match entry.metadata() {
                    Ok(meta) => meta,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(VfsError::io(format!("stat {child}"), e)),
                };
                if meta.is_dir() {
                    if filter.enters_dir(&child) {
                        pending.push((entry.path(), child));
                    }
                    continue;
                }
                if !filter.covers_file(&child) {
                    continue;
                }
                if meta.file_type().is_symlink() {
                    let target = std::fs::read_link(entry.path())
                        .map_err(|e| VfsError::io(format!("reading link {child}"), e))?;
                    tree.insert(child, FileMeta::symlink(&target.to_string_lossy()));
                } else if meta.is_file() {
                    let print = fingerprint(&meta);
                    let cached = self
                        .lock_hashes()
                        .get(&child)
                        .filter(|(p, _)| *p == print)
                        .map(|(_, sha)| sha.clone());
                    let sha256 = match cached {
                        Some(sha) => sha,
                        None => match hash_file(&entry.path()) {
                            Ok(sha) => sha,
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(e) => return Err(VfsError::io(format!("hashing {child}"), e)),
                        },
                    };
                    if settled(&meta, scan_start) {
                        seen.insert(child.clone(), (print, sha256.clone()));
                    }
                    tree.insert(
                        child,
                        FileMeta {
                            kind: FileKind::File,
                            size: meta.len(),
                            sha256,
                            executable: meta.permissions().mode() & 0o111 != 0,
                            link: None,
                        },
                    );
                }
            }
        }
        *self.lock_hashes() = seen;
        Ok(tree)
    }

    fn lock_hashes(&self) -> std::sync::MutexGuard<'_, HashMap<String, (Fingerprint, String)>> {
        self.hashes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The directory holding `parts`' leaf, creating each ancestor as a real
    /// directory: a file or link in the way is replaced, never followed.
    fn make_parent(&self, parts: &[&str]) -> Result<PathBuf> {
        let mut dir = self.root.clone();
        for part in &parts[..parts.len() - 1] {
            dir.push(part);
            match std::fs::symlink_metadata(&dir) {
                Ok(meta) if meta.is_dir() => {}
                Ok(_) => {
                    std::fs::remove_file(&dir)
                        .map_err(|e| VfsError::io(format!("replacing {}", dir.display()), e))?;
                    std::fs::create_dir(&dir)
                        .map_err(|e| VfsError::io(format!("creating {}", dir.display()), e))?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    std::fs::create_dir(&dir)
                        .map_err(|e| VfsError::io(format!("creating {}", dir.display()), e))?;
                }
                Err(e) => return Err(VfsError::io(format!("stat {}", dir.display()), e)),
            }
        }
        Ok(dir)
    }

    /// The existing parent directory of `parts`' leaf, or `None` when an
    /// ancestor is missing or is not a real directory (a link is never
    /// followed out of the root).
    fn existing_parent(&self, parts: &[&str]) -> Result<Option<PathBuf>> {
        let mut dir = self.root.clone();
        for part in &parts[..parts.len() - 1] {
            dir.push(part);
            match std::fs::symlink_metadata(&dir) {
                Ok(meta) if meta.is_dir() => {}
                Ok(_) => return Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(VfsError::io(format!("stat {}", dir.display()), e)),
            }
        }
        Ok(Some(dir))
    }

    fn write(&self, tar: &[u8]) -> Result<()> {
        for file in read_tar(tar, |_| true)? {
            let parts = clean_relative(&file.path)
                .ok_or_else(|| VfsError::PathEscape(file.path.clone()))?;
            let parent = self.make_parent(&parts)?;
            let leaf = parent.join(parts[parts.len() - 1]);
            if std::fs::symlink_metadata(&leaf).is_ok_and(|m| m.is_dir()) {
                std::fs::remove_dir_all(&leaf)
                    .map_err(|e| VfsError::io(format!("replacing {}", leaf.display()), e))?;
            }
            let temp = parent.join(format!(
                ".{}.vfs-{}-{}",
                parts[parts.len() - 1],
                std::process::id(),
                TEMP_ID.fetch_add(1, Ordering::Relaxed)
            ));
            let result = write_one(&file, &temp).and_then(|()| {
                std::fs::rename(&temp, &leaf)
                    .map_err(|e| VfsError::io(format!("placing {}", leaf.display()), e))
            });
            if result.is_err() {
                let _ = std::fs::remove_file(&temp);
            }
            result?;
        }
        Ok(())
    }

    fn remove(&self, paths: &[String]) -> Result<()> {
        for path in paths {
            let parts = clean_relative(path).ok_or_else(|| VfsError::PathEscape(path.clone()))?;
            let Some(parent) = self.existing_parent(&parts)? else {
                continue;
            };
            let leaf = parent.join(parts[parts.len() - 1]);
            match std::fs::symlink_metadata(&leaf) {
                Ok(meta) if meta.is_dir() => continue,
                Ok(_) => std::fs::remove_file(&leaf)
                    .map_err(|e| VfsError::io(format!("removing {}", leaf.display()), e))?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(VfsError::io(format!("stat {}", leaf.display()), e)),
            }
            // Prune the directories the removal emptied, up to the root.
            let mut dir = parent;
            while dir != self.root && std::fs::remove_dir(&dir).is_ok() {
                if !dir.pop() {
                    break;
                }
            }
        }
        Ok(())
    }

    fn read(&self, paths: &[String]) -> Result<Vec<u8>> {
        let mut writer = TarWriter::new();
        for path in paths {
            let parts = clean_relative(path).ok_or_else(|| VfsError::PathEscape(path.clone()))?;
            let Some(parent) = self.existing_parent(&parts)? else {
                continue;
            };
            let leaf = parent.join(parts[parts.len() - 1]);
            let meta = match std::fs::symlink_metadata(&leaf) {
                Ok(meta) => meta,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(VfsError::io(format!("stat {}", leaf.display()), e)),
            };
            let mtime = u64::try_from(meta.mtime()).unwrap_or(0);
            let file = if meta.file_type().is_symlink() {
                let target = std::fs::read_link(&leaf)
                    .map_err(|e| VfsError::io(format!("reading link {path}"), e))?;
                TarFile {
                    path: parts.join("/"),
                    meta: FileMeta::symlink(&target.to_string_lossy()),
                    body: Vec::new(),
                    mtime,
                }
            } else if meta.is_file() {
                let body = match std::fs::read(&leaf) {
                    Ok(body) => body,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(VfsError::io(format!("reading {path}"), e)),
                };
                TarFile {
                    path: parts.join("/"),
                    meta: FileMeta::file(&body, meta.permissions().mode() & 0o111 != 0),
                    body,
                    mtime,
                }
            } else {
                continue;
            };
            writer.append(&file)?;
        }
        writer.finish()
    }
}

fn write_one(file: &TarFile, temp: &Path) -> Result<()> {
    match file.meta.kind {
        FileKind::File => {
            std::fs::write(temp, &file.body)
                .map_err(|e| VfsError::io(format!("writing {}", file.path), e))?;
            let mode = if file.meta.executable { 0o755 } else { 0o644 };
            std::fs::set_permissions(temp, std::fs::Permissions::from_mode(mode))
                .map_err(|e| VfsError::io(format!("chmod {}", file.path), e))
        }
        FileKind::Symlink => {
            let target = file.meta.link.as_deref().unwrap_or_default();
            std::os::unix::fs::symlink(target, temp)
                .map_err(|e| VfsError::io(format!("linking {}", file.path), e))
        }
    }
}

fn hash_file(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}
