//! tar + zstd of a workspace directory, and the inverse (§11a.2).
//!
//! Packing writes the archive to a spool file so the upload has a known
//! length. Unpacking refuses any entry whose path would leave the destination:
//! absolute paths, `..`, and links (including link targets) that resolve
//! outside it.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use daimyo_archive::journal::is_excluded_workspace_path;
use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use sha2::{Digest, Sha256};

use crate::error::Error;

/// Monotonic spool filename counter so concurrent packs never share a path.
static SPOOL_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Next unique spool sequence number for this process.
pub(crate) fn next_spool_id() -> u64 {
    SPOOL_COUNTER.fetch_add(1, Ordering::Relaxed)
}

/// Hard cap on a saved workspace (§17). Checked while packing, before upload.
pub const MAX_ARCHIVE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Bytes and digest of one packed workspace.
#[derive(Debug)]
pub struct Packed {
    /// The spool file holding the tar.zst. Removed with this value.
    pub path: PathBuf,
    /// Size of the archive object, in bytes.
    pub bytes: u64,
    /// Lowercase hex SHA-256 of the archive bytes.
    pub sha256: String,
    /// Relative paths whose content changed while the fixed-size entry was read.
    pub changed_files: Vec<String>,
}

impl Packed {
    /// Deletes the spool file. Idempotent.
    pub fn remove(&self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A caller that stops waiting, such as a save that ran out of time, never
/// gets to [`Packed::remove`]. Its archive would stay and count towards the
/// run's disk limit.
impl Drop for Packed {
    fn drop(&mut self) {
        self.remove();
    }
}

/// Packs `workspace` into a zstd-compressed tar under `spool_dir`.
///
/// Returns [`Error::TooLarge`] once the tree crosses [`MAX_ARCHIVE_BYTES`];
/// no spool file is created, so nothing is left to upload.
pub fn pack(workspace: &Path, spool_dir: &Path) -> Result<Packed, Error> {
    let bytes = dir_bytes(workspace)?;
    if bytes > MAX_ARCHIVE_BYTES {
        return Err(Error::TooLarge);
    }
    std::fs::create_dir_all(spool_dir).map_err(|source| Error::Io {
        context: "creating the snapshot spool directory".to_owned(),
        source,
    })?;
    let spool = spool_dir.join(format!(
        "snapshot-{}-{}.tar.zst",
        std::process::id(),
        next_spool_id()
    ));
    let file = File::create(&spool).map_err(|source| Error::Io {
        context: format!("creating {}", spool.display()),
        source,
    })?;
    let result = pack_into(workspace, file);
    match result {
        Ok((written, sha256, changed_files)) => Ok(Packed {
            path: spool,
            bytes: written,
            sha256,
            changed_files,
        }),
        Err(error) => {
            let _ = std::fs::remove_file(&spool);
            Err(error)
        }
    }
}

/// Sums regular-file sizes under `workspace`, stopping past [`MAX_ARCHIVE_BYTES`].
///
/// Symlinks are not followed. The tar overhead is small next to the 5 GiB cap,
/// so a tree under the cap cannot produce an archive over it. Transient child
/// entries that vanish mid-walk (`NotFound`) are skipped rather than aborting.
fn dir_bytes(workspace: &Path) -> Result<u64, Error> {
    let mut total = 0_u64;
    let mut pending = vec![workspace.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(source) if source.kind() == io::ErrorKind::NotFound && dir != workspace => continue,
            Err(source) => {
                return Err(Error::Io {
                    context: format!("reading {}", dir.display()),
                    source,
                });
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(source) if source.kind() == io::ErrorKind::NotFound => continue,
                Err(source) => {
                    return Err(Error::Io {
                        context: format!("reading {}", dir.display()),
                        source,
                    });
                }
            };
            let entry_path = entry.path();
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(source) if source.kind() == io::ErrorKind::NotFound => continue,
                Err(source) => {
                    return Err(Error::Io {
                        context: format!("statting {}", entry_path.display()),
                        source,
                    });
                }
            };
            if meta.is_dir() {
                let relative = entry_path.strip_prefix(workspace).unwrap_or(&entry_path);
                if !is_excluded_workspace_path(relative) {
                    pending.push(entry_path);
                }
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
                if total > MAX_ARCHIVE_BYTES {
                    return Err(Error::TooLarge);
                }
            }
        }
    }
    Ok(total)
}

/// Writes the archive to `file`, hashing and counting as it goes.
fn pack_into(workspace: &Path, file: File) -> Result<(u64, String, Vec<String>), Error> {
    let hashing = HashingWriter::new(file);
    let mut encoder =
        zstd::stream::write::Encoder::new(hashing, 3).map_err(|source| Error::Io {
            context: "starting zstd".to_owned(),
            source,
        })?;
    let workspace_fd = open_dir_root(workspace).map_err(|source| Error::Io {
        context: format!("opening {}", workspace.display()),
        source,
    })?;
    let mut changed_files = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut encoder);
        builder.follow_symlinks(false);
        append_tree_at(
            &mut builder,
            &workspace_fd,
            workspace,
            Path::new("."),
            &mut changed_files,
        )
        .map_err(|source| Error::Io {
            context: format!("archiving {}", workspace.display()),
            source,
        })?;
        builder.finish().map_err(|source| Error::Io {
            context: "finishing the tar archive".to_owned(),
            source,
        })?;
    }
    let hashing = encoder.finish().map_err(|source| Error::Io {
        context: "finishing zstd".to_owned(),
        source,
    })?;
    let (bytes, sha256) = hashing.finish()?;
    Ok((bytes, sha256, changed_files))
}

/// Opens a trusted root directory as an `O_DIRECTORY | O_CLOEXEC` handle.
pub(crate) fn open_dir_root(path: &Path) -> io::Result<OwnedFd> {
    rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)
}

/// Opens a direct child directory beneath `parent`, never following symlinks.
pub(crate) fn open_dir_nofollow(parent: &OwnedFd, name: &OsStr) -> rustix::io::Result<OwnedFd> {
    rustix::fs::openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// Walks every parent component of a validated relative path beneath `root`
/// without following symlinks, returning `(parent_dir_fd, leaf_name)`.
pub(crate) fn open_parent_nofollow(
    root: &OwnedFd,
    rel: &Path,
) -> rustix::io::Result<(OwnedFd, OsString)> {
    let mut components = rel.components().peekable();
    let mut dir = root.try_clone().map_err(|_| rustix::io::Errno::BADF)?;
    while let Some(component) = components.next() {
        let Component::Normal(part) = component else {
            return Err(rustix::io::Errno::INVAL);
        };
        if components.peek().is_none() {
            return Ok((dir, part.to_os_string()));
        }
        dir = open_dir_nofollow(&dir, part)?;
    }
    Err(rustix::io::Errno::INVAL)
}

/// Keep every entry at its declared size even while the source changes.
/// Growth is excluded; truncation is zero-padded like a live GNU tar backup.
#[cfg(test)]
pub(crate) fn append_entry<W: Write>(
    builder: &mut tar::Builder<W>,
    path: &Path,
    name: &Path,
) -> io::Result<bool> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "archive entry has no parent")
    })?;
    let leaf = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "archive entry has no name"))?;
    let parent_fd = open_dir_root(parent)?;
    append_entry_in_dir(builder, &parent_fd, leaf, name, Some(path))
}

/// Appends one workspace-relative entry strictly beneath `root` using
/// `openat` + `O_NOFOLLOW`, refusing any symlink in ancestor directories.
pub(crate) fn append_entry_at<W: Write>(
    builder: &mut tar::Builder<W>,
    root: &OwnedFd,
    rel: &Path,
    name: &Path,
    display_path: Option<&Path>,
) -> io::Result<bool> {
    let (parent_fd, leaf) = open_parent_nofollow(root, rel).map_err(|errno| match errno {
        rustix::io::Errno::NOENT => io::Error::from(io::ErrorKind::NotFound),
        rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR => io::Error::new(
            io::ErrorKind::InvalidData,
            "archive entry ancestor traverses a symlink or non-directory",
        ),
        other => io::Error::from(other),
    })?;
    append_entry_in_dir(builder, &parent_fd, &leaf, name, display_path)
}

fn append_entry_in_dir<W: Write>(
    builder: &mut tar::Builder<W>,
    parent_fd: &OwnedFd,
    leaf: &OsStr,
    name: &Path,
    display_path: Option<&Path>,
) -> io::Result<bool> {
    let stat =
        rustix::fs::statat(parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    let kind = FileType::from_raw_mode(stat.st_mode as _);
    // A Unix socket has no content and tar cannot hold it; whatever listened
    // on it is gone after a restore anyway. Harnesses leave them in the home
    // (omp's daemon `broker.sock`), and one used to fail every journal sync.
    if kind == FileType::Socket {
        return Ok(false);
    }
    if kind == FileType::Symlink {
        let target =
            rustix::fs::readlinkat(parent_fd, leaf, Vec::new()).map_err(io::Error::from)?;
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_mode(stat_mode_bits(stat.st_mode));
        header.set_mtime(u64::try_from(stat.st_mtime).unwrap_or(0));
        header.set_size(0);
        builder.append_link(
            &mut header,
            name,
            Path::new(&OsString::from_vec(target.into_bytes())),
        )?;
        return Ok(false);
    }
    if kind == FileType::Directory {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Directory);
        header.set_mode(stat_mode_bits(stat.st_mode));
        header.set_mtime(u64::try_from(stat.st_mtime).unwrap_or(0));
        header.set_size(0);
        builder.append_data(&mut header, name, io::empty())?;
        return Ok(false);
    }
    if kind != FileType::RegularFile {
        return Ok(false);
    }
    #[cfg(test)]
    NEXT_FILE_OPEN.with(|action| {
        if let Some(action) = action.borrow_mut().take() {
            action()?;
        }
        Ok::<_, io::Error>(())
    })?;
    let fd = rustix::fs::openat(
        parent_fd,
        leaf,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| match errno {
        rustix::io::Errno::LOOP => io::Error::new(
            io::ErrorKind::InvalidData,
            "archive entry changed identity before open",
        ),
        other => io::Error::from(other),
    })?;
    let mut file = File::from(fd);
    let before = file.metadata()?;
    // A concurrent write is a live backup; a swapped identity may point at
    // sidecar-only credentials and must never be read into the workspace.
    #[allow(clippy::unnecessary_cast)]
    let changed_identity = !before.is_file()
        || (stat.st_dev as u64) != before.dev()
        || (stat.st_ino as u64) != before.ino();
    if changed_identity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "archive entry changed identity before open",
        ));
    }
    let mut header = tar::Header::new_gnu();
    header.set_metadata(&before);
    let mut reader = PaddedReader {
        inner: (&mut file).take(before.len()),
        remaining: before.len(),
        padded: false,
        #[cfg(test)]
        on_read: display_path.and_then(take_file_read_hook),
    };
    builder.append_data(&mut header, name, &mut reader)?;
    let _ = display_path;
    let changed = reader.padded
        || !same_stat_and_metadata(&stat, &before)
        || !file
            .metadata()
            .is_ok_and(|after| same_file_state(&before, &after))
        || !rustix::fs::statat(parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW)
            .is_ok_and(|after| same_stat_and_metadata(&after, &before));
    Ok(changed)
}

struct PaddedReader<R> {
    inner: R,
    remaining: u64,
    padded: bool,
    /// A test's mutation to run before this file's first read.
    #[cfg(test)]
    on_read: Option<ReadMutation>,
}

impl<R: Read> Read for PaddedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(action) = self.on_read.take() {
            action()?;
        }
        let capacity = self.remaining.min(buffer.len() as u64) as usize;
        if capacity == 0 {
            return Ok(0);
        }
        let mut read = if self.padded {
            0
        } else {
            self.inner.read(&mut buffer[..capacity])?
        };
        if read == 0 {
            buffer[..capacity].fill(0);
            read = capacity;
            self.padded = true;
        }
        self.remaining -= read as u64;
        Ok(read)
    }
}

#[cfg(test)]
type ReadMutation = Box<dyn FnOnce() -> io::Result<()> + Send>;

#[cfg(test)]
thread_local! {
    static NEXT_FILE_OPEN: std::cell::RefCell<Option<ReadMutation>> = const { std::cell::RefCell::new(None) };
}

/// Mutations tests queue for a file's next read, keyed by the file's path.
/// Process-wide because packing runs on a blocking thread, not the test's;
/// keyed by path so tests running in parallel never take each other's.
#[cfg(test)]
static NEXT_FILE_READ: std::sync::Mutex<Vec<(std::path::PathBuf, ReadMutation)>> =
    std::sync::Mutex::new(Vec::new());

/// Runs `action` just before the archiver next reads `path`.
#[cfg(test)]
pub(crate) fn on_next_file_read(
    path: &Path,
    action: impl FnOnce() -> io::Result<()> + Send + 'static,
) {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_owned());
    NEXT_FILE_READ
        .lock()
        .expect("the read hooks are not poisoned")
        .push((path, Box::new(action)));
}

#[cfg(test)]
fn take_file_read_hook(path: &Path) -> Option<ReadMutation> {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_owned());
    let mut pending = NEXT_FILE_READ
        .lock()
        .expect("the read hooks are not poisoned");
    let index = pending.iter().position(|(queued, _)| *queued == path)?;
    Some(pending.swap_remove(index).1)
}

#[allow(clippy::unnecessary_cast)]
fn same_stat_and_metadata(stat: &rustix::fs::Stat, meta: &std::fs::Metadata) -> bool {
    (stat.st_dev as u64) == meta.dev()
        && (stat.st_ino as u64) == meta.ino()
        && (stat.st_size as u64) == meta.len()
        && (stat.st_mtime as i64) == meta.mtime()
        && (stat.st_mtime_nsec as i64) == meta.mtime_nsec()
        && (stat.st_ctime as i64) == meta.ctime()
        && (stat.st_ctime_nsec as i64) == meta.ctime_nsec()
}

fn same_file_state(before: &std::fs::Metadata, after: &std::fs::Metadata) -> bool {
    before.dev() == after.dev()
        && before.ino() == after.ino()
        && before.len() == after.len()
        && before.mtime() == after.mtime()
        && before.mtime_nsec() == after.mtime_nsec()
        && before.ctime() == after.ctime()
        && before.ctime_nsec() == after.ctime_nsec()
}

fn stat_mode_bits(mode: impl Into<u32>) -> u32 {
    mode.into() & 0o777
}

fn append_tree_at<W: Write>(
    builder: &mut tar::Builder<W>,
    dir_fd: &OwnedFd,
    path: &Path,
    name: &Path,
    changed_files: &mut Vec<String>,
) -> io::Result<()> {
    let dir_stat = rustix::fs::fstat(dir_fd).map_err(io::Error::from)?;
    let mut dir_header = tar::Header::new_gnu();
    dir_header.set_entry_type(tar::EntryType::Directory);
    dir_header.set_mode(stat_mode_bits(dir_stat.st_mode));
    dir_header.set_mtime(u64::try_from(dir_stat.st_mtime).unwrap_or(0));
    dir_header.set_size(0);
    builder.append_data(&mut dir_header, name, io::empty())?;

    let dup_fd = dir_fd.try_clone()?;
    let dir = rustix::fs::Dir::read_from(dup_fd).map_err(io::Error::from)?;
    for entry in dir {
        let entry = match entry {
            Ok(entry) => entry,
            Err(rustix::io::Errno::NOENT) => continue,
            Err(errno) => return Err(io::Error::from(errno)),
        };
        let raw_name = entry.file_name().to_bytes();
        if raw_name == b"." || raw_name == b".." {
            continue;
        }
        let file_name = OsString::from_vec(raw_name.to_vec());
        let child_name = name.join(&file_name);
        let child_path = path.join(&file_name);
        let stat = match rustix::fs::statat(dir_fd, &file_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => continue,
            Err(errno) => return Err(io::Error::from(errno)),
        };
        let kind = FileType::from_raw_mode(stat.st_mode as _);
        if kind == FileType::Directory {
            if is_excluded_workspace_path(&child_name) {
                continue;
            }
            let child_fd = match open_dir_nofollow(dir_fd, &file_name) {
                Ok(fd) => fd,
                Err(rustix::io::Errno::NOENT) => continue,
                Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "archive directory changed identity before open",
                    ));
                }
                Err(errno) => return Err(io::Error::from(errno)),
            };
            append_tree_at(builder, &child_fd, &child_path, &child_name, changed_files)?;
        } else {
            match append_entry_in_dir(builder, dir_fd, &file_name, &child_name, Some(&child_path)) {
                Ok(true) => {
                    changed_files.push(
                        child_name
                            .strip_prefix(".")
                            .unwrap_or(&child_name)
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
                Ok(false) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

/// Extracts a tar.zst from `archive` into `dest`, preserving modes and links.
///
/// `dest` is created if missing; its own mode is left as it is, so the
/// archive's root entry (`./`) restores nothing. Every entry path and every
/// link target is resolved against `dest` and rejected when it would land
/// outside.
pub fn unpack(archive: &Path, dest: &Path) -> Result<(), Error> {
    let file = File::open(archive).map_err(|source| Error::Io {
        context: format!("opening {}", archive.display()),
        source,
    })?;
    unpack_reader(file, dest)
}

/// Extracts a tar.zst stream from `reader` into `dest`, preserving modes and
/// links without requiring an intermediate spool file on disk.
///
/// Enforces the exact same path-escape, symlink, hardlink and destination-root
/// guards as [`unpack`].
pub fn unpack_reader<R: Read>(reader: R, dest: &Path) -> Result<(), Error> {
    std::fs::create_dir_all(dest).map_err(|source| Error::Io {
        context: format!("creating {}", dest.display()),
        source,
    })?;
    let dest = dest.canonicalize().map_err(|source| Error::Io {
        context: format!("resolving {}", dest.display()),
        source,
    })?;
    let root_fd = open_dir_root(&dest).map_err(|source| Error::Io {
        context: format!("opening {}", dest.display()),
        source,
    })?;
    let decoder = zstd::stream::read::Decoder::new(reader).map_err(|source| Error::Io {
        context: "opening the zstd archive".to_owned(),
        source,
    })?;
    let mut archive = tar::Archive::new(decoder);
    let entries = archive.entries().map_err(|source| Error::Io {
        context: "reading the tar archive".to_owned(),
        source,
    })?;
    for entry in entries {
        let mut entry = entry.map_err(|source| Error::Io {
            context: "reading a tar entry".to_owned(),
            source,
        })?;
        let raw = entry
            .path()
            .map_err(|source| Error::Io {
                context: "reading a tar entry path".to_owned(),
                source,
            })?
            .into_owned();
        let raw_display = raw.display().to_string();
        let rel = safe_relative(&raw).map_err(|source| Error::PathEscape {
            entry: raw_display.clone(),
            source,
        })?;
        // The `./` entry is the destination itself: the pod's `/workspace`
        // mount, whose owner and mode belong to the volume (an emptyDir the
        // sidecar's uid may not chmod). Only the entries under it are restored.
        if rel.as_os_str().is_empty() {
            if entry.header().entry_type().is_dir() {
                continue;
            }
            return Err(Error::PathEscape {
                entry: raw_display,
                source: io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a non-directory entry names the destination",
                ),
            });
        }
        let target = dest.join(&rel);
        // `..` was already rejected; this catches a path that still escapes
        // once separators and prefixes are normalized.
        if !target.starts_with(&dest) {
            return Err(Error::PathEscape {
                entry: raw_display,
                source: io::Error::new(io::ErrorKind::InvalidData, "entry escapes the destination"),
            });
        }
        let (parent_fd, leaf) = ensure_parent_dir_nofollow(&root_fd, &rel, &raw_display)?;
        let kind = entry.header().entry_type();
        if kind.is_symlink() || kind.is_hard_link() {
            let link = entry
                .link_name()
                .map_err(|source| Error::Io {
                    context: "reading a link target".to_owned(),
                    source,
                })?
                .map(std::borrow::Cow::into_owned);
            let Some(link) = link else {
                return Err(Error::PathEscape {
                    entry: raw_display,
                    source: io::Error::new(io::ErrorKind::InvalidData, "link has no target"),
                });
            };
            ensure_link_stays(&dest, &target, &link)?;
            if kind.is_hard_link() {
                let linked =
                    resolve_link(&dest, &target, &link).map_err(|source| Error::PathEscape {
                        entry: raw_display.clone(),
                        source,
                    })?;
                let linked_rel = linked.strip_prefix(&dest).map_err(|_| Error::PathEscape {
                    entry: raw_display.clone(),
                    source: io::Error::new(
                        io::ErrorKind::InvalidData,
                        "hard link target escapes the destination",
                    ),
                })?;
                let (linked_parent_fd, linked_leaf) = open_parent_nofollow(&root_fd, linked_rel)
                    .map_err(|errno| match errno {
                        rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR => Error::PathEscape {
                            entry: raw_display.clone(),
                            source: io::Error::new(
                                io::ErrorKind::InvalidData,
                                "hard link target traverses a symlink",
                            ),
                        },
                        other => Error::Io {
                            context: format!("resolving hard link target for {raw_display}"),
                            source: io::Error::from(other),
                        },
                    })?;
                let target_stat =
                    rustix::fs::statat(&linked_parent_fd, &linked_leaf, AtFlags::SYMLINK_NOFOLLOW)
                        .map_err(|source| Error::Io {
                            context: format!("statting hard link target for {raw_display}"),
                            source: io::Error::from(source),
                        })?;
                if FileType::from_raw_mode(target_stat.st_mode as _) == FileType::Symlink {
                    return Err(Error::PathEscape {
                        entry: raw_display,
                        source: io::Error::new(
                            io::ErrorKind::InvalidData,
                            "hard link targets a symlink",
                        ),
                    });
                }
                create_hard_link_at(
                    &linked_parent_fd,
                    &linked_leaf,
                    &parent_fd,
                    &leaf,
                    &raw_display,
                )?;
            } else {
                create_symlink_at(&parent_fd, &leaf, &link, &raw_display)?;
            }
        } else if kind.is_dir() {
            ensure_dir_at(
                &parent_fd,
                &leaf,
                entry.header().mode().unwrap_or(0o755),
                &raw_display,
            )?;
        } else if kind.is_file() {
            extract_file_at(&parent_fd, &leaf, &mut entry, &raw_display)?;
        } else {
            return Err(Error::PathEscape {
                entry: raw_display,
                source: io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported tar entry type {kind:?}"),
                ),
            });
        }
    }
    Ok(())
}

/// Ensures every parent directory of `rel` exists as a real directory beneath
/// `root_fd`, never following symlinks, and returns `(parent_dir_fd, leaf)`.
fn ensure_parent_dir_nofollow(
    root_fd: &OwnedFd,
    rel: &Path,
    entry_display: &str,
) -> Result<(OwnedFd, OsString), Error> {
    let mut components = rel.components().peekable();
    let mut cur = root_fd.try_clone().map_err(|source| Error::Io {
        context: format!("cloning destination handle for {entry_display}"),
        source,
    })?;
    while let Some(component) = components.next() {
        let Component::Normal(part) = component else {
            return Err(Error::PathEscape {
                entry: entry_display.to_owned(),
                source: io::Error::new(io::ErrorKind::InvalidData, "entry escapes the destination"),
            });
        };
        if components.peek().is_none() {
            return Ok((cur, part.to_os_string()));
        }
        cur = match open_dir_nofollow(&cur, part) {
            Ok(next) => next,
            Err(rustix::io::Errno::NOENT) => {
                match rustix::fs::mkdirat(&cur, part, Mode::from_raw_mode(0o755)) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                    Err(errno) => {
                        return Err(Error::Io {
                            context: format!("creating parent directory for {entry_display}"),
                            source: io::Error::from(errno),
                        });
                    }
                }
                open_dir_nofollow(&cur, part).map_err(|errno| match errno {
                    rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR => Error::PathEscape {
                        entry: entry_display.to_owned(),
                        source: io::Error::new(
                            io::ErrorKind::InvalidData,
                            "entry parent traverses a symlink or non-directory",
                        ),
                    },
                    other => Error::Io {
                        context: format!("opening parent directory for {entry_display}"),
                        source: io::Error::from(other),
                    },
                })?
            }
            Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => {
                return Err(Error::PathEscape {
                    entry: entry_display.to_owned(),
                    source: io::Error::new(
                        io::ErrorKind::InvalidData,
                        "entry parent traverses a symlink or non-directory",
                    ),
                });
            }
            Err(errno) => {
                return Err(Error::Io {
                    context: format!("opening parent directory for {entry_display}"),
                    source: io::Error::from(errno),
                });
            }
        };
    }
    Err(Error::PathEscape {
        entry: entry_display.to_owned(),
        source: io::Error::new(io::ErrorKind::InvalidData, "entry has no file name"),
    })
}

fn ensure_dir_at(
    parent_fd: &OwnedFd,
    leaf: &OsStr,
    mode: u32,
    entry_display: &str,
) -> Result<(), Error> {
    let dir_mode = Mode::from_raw_mode((mode & 0o777) as _);
    match rustix::fs::mkdirat(parent_fd, leaf, dir_mode) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => {}
        Err(errno) => {
            return Err(Error::Io {
                context: format!("creating directory {entry_display}"),
                source: io::Error::from(errno),
            });
        }
    }
    let dir_fd = open_dir_nofollow(parent_fd, leaf).map_err(|errno| match errno {
        rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR => Error::PathEscape {
            entry: entry_display.to_owned(),
            source: io::Error::new(
                io::ErrorKind::InvalidData,
                "directory entry collides with a symlink or non-directory",
            ),
        },
        other => Error::Io {
            context: format!("opening directory {entry_display}"),
            source: io::Error::from(other),
        },
    })?;
    rustix::fs::fchmod(&dir_fd, dir_mode).map_err(|errno| Error::Io {
        context: format!("setting the mode of {entry_display}"),
        source: io::Error::from(errno),
    })
}

fn unlink_non_dir_if_exists(
    parent_fd: &OwnedFd,
    leaf: &OsStr,
    entry_display: &str,
) -> Result<(), Error> {
    let stat = rustix::fs::statat(parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(|errno| {
        Error::Io {
            context: format!("statting existing {entry_display}"),
            source: io::Error::from(errno),
        }
    })?;
    if FileType::from_raw_mode(stat.st_mode as _) == FileType::Directory {
        return Err(Error::Io {
            context: format!("replacing directory {entry_display}"),
            source: io::Error::from(io::ErrorKind::IsADirectory),
        });
    }
    match rustix::fs::unlinkat(parent_fd, leaf, AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
        Err(errno) => Err(Error::Io {
            context: format!("removing existing {entry_display}"),
            source: io::Error::from(errno),
        }),
    }
}

fn create_symlink_at(
    parent_fd: &OwnedFd,
    leaf: &OsStr,
    target: &Path,
    entry_display: &str,
) -> Result<(), Error> {
    match rustix::fs::symlinkat(target, parent_fd, leaf) {
        Ok(()) => Ok(()),
        Err(rustix::io::Errno::EXIST) => {
            unlink_non_dir_if_exists(parent_fd, leaf, entry_display)?;
            rustix::fs::symlinkat(target, parent_fd, leaf).map_err(|errno| Error::Io {
                context: format!("linking {entry_display}"),
                source: io::Error::from(errno),
            })
        }
        Err(errno) => Err(Error::Io {
            context: format!("linking {entry_display}"),
            source: io::Error::from(errno),
        }),
    }
}

fn create_hard_link_at(
    target_parent_fd: &OwnedFd,
    target_leaf: &OsStr,
    link_parent_fd: &OwnedFd,
    link_leaf: &OsStr,
    entry_display: &str,
) -> Result<(), Error> {
    match rustix::fs::linkat(
        target_parent_fd,
        target_leaf,
        link_parent_fd,
        link_leaf,
        AtFlags::empty(),
    ) {
        Ok(()) => Ok(()),
        Err(rustix::io::Errno::EXIST) => {
            unlink_non_dir_if_exists(link_parent_fd, link_leaf, entry_display)?;
            rustix::fs::linkat(
                target_parent_fd,
                target_leaf,
                link_parent_fd,
                link_leaf,
                AtFlags::empty(),
            )
            .map_err(|errno| Error::Io {
                context: format!("linking {entry_display}"),
                source: io::Error::from(errno),
            })
        }
        Err(errno) => Err(Error::Io {
            context: format!("linking {entry_display}"),
            source: io::Error::from(errno),
        }),
    }
}

fn extract_file_at<R: Read>(
    parent_fd: &OwnedFd,
    leaf: &OsStr,
    entry: &mut tar::Entry<'_, R>,
    entry_display: &str,
) -> Result<(), Error> {
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let create_mode = Mode::from_raw_mode(0o600);
    let fd = match rustix::fs::openat(parent_fd, leaf, flags, create_mode) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::EXIST) => {
            unlink_non_dir_if_exists(parent_fd, leaf, entry_display)?;
            rustix::fs::openat(parent_fd, leaf, flags, create_mode).map_err(|errno| Error::Io {
                context: format!("extracting {entry_display}"),
                source: io::Error::from(errno),
            })?
        }
        Err(errno) => {
            return Err(Error::Io {
                context: format!("extracting {entry_display}"),
                source: io::Error::from(errno),
            });
        }
    };
    let mut file = File::from(fd);
    io::copy(entry, &mut file).map_err(|source| Error::Io {
        context: format!("extracting {entry_display}"),
        source,
    })?;
    file.flush().map_err(|source| Error::Io {
        context: format!("flushing {entry_display}"),
        source,
    })?;
    if let Ok(mtime) = entry.header().mtime() {
        let _ = file.set_modified(UNIX_EPOCH + Duration::from_secs(mtime));
    }
    let final_mode = entry.header().mode().unwrap_or(0o644) & 0o777;
    rustix::fs::fchmod(&file, Mode::from_raw_mode(final_mode as _)).map_err(|errno| Error::Io {
        context: format!("setting the mode of {entry_display}"),
        source: io::Error::from(errno),
    })
}

/// A relative path with no `..`, no absolute prefix, and no blank segments
/// that would let the entry climb out.
pub(crate) fn safe_relative(path: &Path) -> io::Result<PathBuf> {
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                if part.is_empty() || part == "." || part == ".." {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "entry path escapes the destination",
                    ));
                }
                clean.push(part);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "entry path escapes the destination",
                ));
            }
        }
    }
    Ok(clean)
}

/// Rejects a link whose target, resolved from the link's directory, leaves `dest`.
fn ensure_link_stays(dest: &Path, link_path: &Path, target: &Path) -> Result<(), Error> {
    let resolved = resolve_link(dest, link_path, target).map_err(|source| Error::PathEscape {
        entry: link_path.display().to_string(),
        source,
    })?;
    if resolved.starts_with(dest) {
        Ok(())
    } else {
        Err(Error::PathEscape {
            entry: link_path.display().to_string(),
            source: io::Error::new(
                io::ErrorKind::InvalidData,
                "link target escapes the destination",
            ),
        })
    }
}

/// Joins a link target onto the link's parent and normalizes `.` and `..`.
fn resolve_link(dest: &Path, link_path: &Path, target: &Path) -> io::Result<PathBuf> {
    let base = link_path.parent().unwrap_or(dest);
    let mut out = if target.is_absolute() {
        PathBuf::new()
    } else {
        base.to_path_buf()
    };
    for component in target.components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "link target escapes the destination",
                    ));
                }
            }
            Component::RootDir => out = PathBuf::from("/"),
            Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "link target escapes the destination",
                ));
            }
        }
    }
    Ok(out)
}

/// Counts and hashes every byte written, and stops at [`MAX_ARCHIVE_BYTES`].
pub(crate) struct HashingWriter<W> {
    inner: W,
    hash: Sha256,
    bytes: u64,
}

impl<W: Write> HashingWriter<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            inner,
            hash: Sha256::new(),
            bytes: 0,
        }
    }

    pub(crate) fn finish(self) -> Result<(u64, String), Error> {
        Ok((self.bytes, hex::encode(self.hash.finalize())))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let next = self.bytes.saturating_add(buf.len() as u64);
        if next > MAX_ARCHIVE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "archive exceeds the 5 GiB cap",
            ));
        }
        let written = self.inner.write(buf)?;
        self.hash.update(&buf[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod consistency_tests {
    use super::*;
    use std::io::Read;

    struct MutatingWriter {
        bytes: Vec<u8>,
        path: PathBuf,
        grow: bool,
        mutated: bool,
    }

    impl Write for MutatingWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.bytes.extend_from_slice(bytes);
            // tar writes the stat-derived header before reading file data.
            if !self.mutated {
                self.mutated = true;
                if self.grow {
                    let mut file = std::fs::OpenOptions::new().append(true).open(&self.path)?;
                    file.write_all(&[0xb5; 1024])?;
                } else {
                    File::options().write(true).open(&self.path)?.set_len(512)?;
                }
            }
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn captures_changed_file(grow: bool) {
        let root =
            std::env::temp_dir().join(format!("daimyo-pack-race-{}", ulid::Ulid::generate()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("changing.bin");
        std::fs::write(&path, [0xa5; 1024]).unwrap();
        let writer = MutatingWriter {
            bytes: Vec::new(),
            path: path.clone(),
            grow,
            mutated: false,
        };
        let mut builder = tar::Builder::new(writer);
        assert!(append_entry(&mut builder, &path, Path::new("changing.bin")).unwrap());
        let mut header = tar::Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, "sentinel", &b"done"[..])
            .unwrap();
        let bytes = builder.into_inner().unwrap().bytes;
        let mut tar = tar::Archive::new(&bytes[..]);
        let entries: Vec<_> = tar
            .entries()
            .unwrap()
            .map(|entry| {
                let mut entry = entry.unwrap();
                let name = entry.path().unwrap().into_owned();
                let mut body = Vec::new();
                entry.read_to_end(&mut body).unwrap();
                (name, body)
            })
            .collect();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, Path::new("changing.bin"));
        assert_eq!(entries[0].1.len(), 1024);
        assert!(entries[0].1[..512].iter().all(|byte| *byte == 0xa5));
        assert!(
            entries[0].1[512..]
                .iter()
                .all(|byte| *byte == if grow { 0xa5 } else { 0 })
        );
        assert_eq!(entries[1], (PathBuf::from("sentinel"), b"done".to_vec()));
        // The next settled capture supersedes the crash-consistent entry.
        let packed = pack(&root, &root.with_extension("spool")).unwrap();
        let restored = root.with_extension("restored");
        unpack(&packed.path, &restored).unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            std::fs::read(restored.join("changing.bin")).unwrap()
        );
        packed.remove();
        std::fs::remove_dir_all(root.with_extension("spool")).unwrap();
        std::fs::remove_dir_all(restored).unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn growing_file_produces_valid_fixed_size_archive() {
        captures_changed_file(true);
    }

    #[test]
    fn truncated_file_produces_valid_zero_padded_archive() {
        captures_changed_file(false);
    }

    #[test]
    fn continuously_appended_file_never_prevents_valid_packs() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let root =
            std::env::temp_dir().join(format!("daimyo-pack-live-{}", ulid::Ulid::generate()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("live.log");
        File::create(&path)
            .unwrap()
            .set_len(8 * 1024 * 1024)
            .unwrap();
        let running = Arc::new(AtomicBool::new(true));
        let writing = running.clone();
        let (ready, started) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let mut file = File::options().append(true).open(path).unwrap();
            file.write_all(&[0xa5; 4096]).unwrap();
            ready.send(()).unwrap();
            while writing.load(Ordering::Relaxed) {
                file.write_all(&[0xa5; 4096]).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        });
        started.recv().unwrap();
        let mut changed = 0;
        for index in 0..8 {
            let packed = pack(&root, &root.with_extension("spool")).unwrap();
            changed += packed.changed_files.len();
            let restored = root.with_extension(format!("restored-{index}"));
            unpack(&packed.path, &restored).unwrap();
            assert!(restored.join("live.log").metadata().unwrap().len() >= 8 * 1024 * 1024);
            packed.remove();
            std::fs::remove_dir_all(restored).unwrap();
        }
        running.store(false, Ordering::Relaxed);
        writer.join().unwrap();
        assert!(
            changed > 0,
            "at least one capture overlaps the continuous writer"
        );
        std::fs::remove_dir_all(root.with_extension("spool")).unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_file_swapped_for_a_symlink_is_never_read() {
        let root =
            std::env::temp_dir().join(format!("daimyo-pack-identity-{}", ulid::Ulid::generate()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("regular");
        let secret = root.with_extension("secret");
        std::fs::write(&path, b"workspace bytes").unwrap();
        std::fs::write(&secret, b"sidecar-only secret").unwrap();
        let swapped = path.clone();
        let target = secret.clone();
        NEXT_FILE_OPEN.with(|action| {
            *action.borrow_mut() = Some(Box::new(move || {
                std::fs::remove_file(&swapped)?;
                std::os::unix::fs::symlink(target, swapped)
            }))
        });
        let mut builder = tar::Builder::new(Vec::new());
        let error = append_entry(&mut builder, &path, Path::new("regular")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            builder.get_ref().is_empty(),
            "no header or secret bytes may be written"
        );
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_file(secret).unwrap();
    }

    #[test]
    fn a_socket_in_the_workspace_is_left_out_and_the_rest_packs() {
        let root = std::env::temp_dir().join(format!("dmy-sock-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(root.join("ws/run")).unwrap();
        std::fs::write(root.join("ws/kept.txt"), b"kept").unwrap();
        // As omp leaves in the harness home: `.omp/run/daemons/<id>/broker.sock`.
        let _listener = std::os::unix::net::UnixListener::bind(root.join("ws/run/b.sock")).unwrap();
        std::fs::create_dir(root.join("spool")).unwrap();
        let packed = pack(&root.join("ws"), &root.join("spool")).unwrap();
        unpack(&packed.path, &root.join("out")).unwrap();
        assert_eq!(std::fs::read(root.join("out/kept.txt")).unwrap(), b"kept");
        assert!(root.join("out/run").is_dir());
        assert!(root.join("out/run/b.sock").symlink_metadata().is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn build_and_cache_directories_are_excluded_at_any_depth_while_daimyo_state_is_kept() {
        let root = std::env::temp_dir().join(format!("dmy-excl-{}", ulid::Ulid::generate()));
        let ws = root.join("ws");
        std::fs::create_dir_all(ws.join("src")).unwrap();
        std::fs::write(ws.join("src/app.ts"), b"export const ok = true;").unwrap();
        // A regular file named `build` (not a directory) is still kept.
        std::fs::write(ws.join("build"), b"#!/bin/sh\necho build\n").unwrap();
        // Harness state under `.daimyo/` must be preserved.
        std::fs::create_dir_all(ws.join(".daimyo/harness/home/.omp")).unwrap();
        std::fs::write(ws.join(".daimyo/harness/sessions.json"), b"{\"s\":1}").unwrap();
        std::fs::write(ws.join(".daimyo/harness/home/.omp/state.json"), b"{}").unwrap();
        // Harness TMPDIR and caches under `.daimyo/harness/` must be excluded,
        // while a user repository's own `tmp/` directory is preserved.
        std::fs::create_dir_all(ws.join(".daimyo/harness/tmp/nix-shell.abc")).unwrap();
        std::fs::write(
            ws.join(".daimyo/harness/tmp/nix-shell.abc/miniflare.sqlite"),
            b"scratch",
        )
        .unwrap();
        std::fs::create_dir_all(ws.join("tmp")).unwrap();
        std::fs::write(ws.join("tmp/fixture.json"), b"{\"keep\":true}").unwrap();
        // Caches under `.daimyo/harness/home/` are still excluded.
        std::fs::create_dir_all(ws.join(".daimyo/harness/home/.cache/nix")).unwrap();
        std::fs::write(ws.join(".daimyo/harness/home/.cache/nix/eval.sqlite"), b"x").unwrap();

        for dir in daimyo_archive::journal::EXCLUDED_WORKSPACE_DIRS {
            if *dir != "build" {
                std::fs::create_dir_all(ws.join(dir)).unwrap();
                std::fs::write(ws.join(dir).join("artifact.bin"), b"junk").unwrap();
            }
            let nested = ws.join("packages/web").join(dir).join("deep");
            std::fs::create_dir_all(&nested).unwrap();
            std::fs::write(nested.join("nested.bin"), b"junk").unwrap();
        }

        std::fs::create_dir_all(root.join("spool")).unwrap();
        let packed = pack(&ws, &root.join("spool")).unwrap();
        let out = root.join("out");
        unpack(&packed.path, &out).unwrap();
        packed.remove();

        assert_eq!(
            std::fs::read(out.join("src/app.ts")).unwrap(),
            b"export const ok = true;"
        );
        assert_eq!(
            std::fs::read(out.join("build")).unwrap(),
            b"#!/bin/sh\necho build\n"
        );
        assert_eq!(
            std::fs::read(out.join("tmp/fixture.json")).unwrap(),
            b"{\"keep\":true}"
        );
        assert_eq!(
            std::fs::read(out.join(".daimyo/harness/sessions.json")).unwrap(),
            b"{\"s\":1}"
        );
        assert_eq!(
            std::fs::read(out.join(".daimyo/harness/home/.omp/state.json")).unwrap(),
            b"{}"
        );
        assert!(!out.join(".daimyo/harness/tmp").exists());
        assert!(!out.join(".daimyo/harness/home/.cache").exists());
        for dir in daimyo_archive::journal::EXCLUDED_WORKSPACE_DIRS {
            if *dir != "build" {
                assert!(!out.join(dir).exists(), "top-level {dir} must be excluded");
            }
            assert!(
                !out.join("packages/web").join(dir).exists(),
                "nested packages/web/{dir} must be excluded"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    fn build_tar_zst(build: impl FnOnce(&mut tar::Builder<&mut Vec<u8>>)) -> Vec<u8> {
        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            build(&mut builder);
            builder.finish().unwrap();
        }
        zstd::stream::encode_all(&tar_bytes[..], 1).unwrap()
    }

    #[test]
    fn unpack_reader_defeats_two_hop_symlink_parent_chaining() {
        let root = std::env::temp_dir().join(format!("dmy-chain-{}", ulid::Ulid::generate()));
        let dest = root.join("run-a");
        let victim_dir = root.join("run-b");
        std::fs::create_dir_all(&dest).unwrap();
        std::fs::create_dir_all(&victim_dir).unwrap();

        // Entry 1: `a/b -> ..` (stays inside dest: dest/a/.. == dest).
        // Entry 2: `a/b/esc -> ..` (syntactically dest/a/b/.. == dest/a,
        //   but if `a/b` were followed on disk it would land at dest/esc -> ..
        //   which escapes into `root`, parent of `dest` and `victim_dir`).
        // Entry 3: `a/b/esc/run-b/pwned.txt` writes into sibling run-b.
        let archive = build_tar_zst(|builder| {
            let mut h1 = tar::Header::new_gnu();
            h1.set_entry_type(tar::EntryType::Symlink);
            h1.set_size(0);
            h1.set_mode(0o777);
            builder.append_link(&mut h1, "a/b", "..").unwrap();

            let mut h2 = tar::Header::new_gnu();
            h2.set_entry_type(tar::EntryType::Symlink);
            h2.set_size(0);
            h2.set_mode(0o777);
            builder.append_link(&mut h2, "a/b/esc", "..").unwrap();

            let payload = b"escaped";
            let mut h3 = tar::Header::new_gnu();
            h3.set_entry_type(tar::EntryType::Regular);
            h3.set_size(payload.len() as u64);
            h3.set_mode(0o644);
            builder
                .append_data(&mut h3, "a/b/esc/run-b/pwned.txt", &payload[..])
                .unwrap();
        });

        let error = unpack_reader(&archive[..], &dest).unwrap_err();
        assert!(
            matches!(error, Error::PathEscape { .. }),
            "expected PathEscape, got {error:?}"
        );
        assert!(
            !dest.join("esc").exists() && dest.join("esc").symlink_metadata().is_err(),
            "escaped symlink must not be created at dest/esc"
        );
        assert!(
            !victim_dir.join("pwned.txt").exists(),
            "sibling run directory must remain untouched"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unpack_reader_refuses_preexisting_symlink_parent() {
        let root = std::env::temp_dir().join(format!("dmy-presym-{}", ulid::Ulid::generate()));
        let dest = root.join("dest");
        let outside = root.join("outside");
        std::fs::create_dir_all(&dest).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, dest.join("escape")).unwrap();

        let archive = build_tar_zst(|builder| {
            let payload = b"pwned";
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Regular);
            header.set_size(payload.len() as u64);
            header.set_mode(0o644);
            builder
                .append_data(&mut header, "escape/secret.txt", &payload[..])
                .unwrap();
        });

        let error = unpack_reader(&archive[..], &dest).unwrap_err();
        assert!(
            matches!(error, Error::PathEscape { .. }),
            "expected PathEscape, got {error:?}"
        );
        assert!(!outside.join("secret.txt").exists());
        std::fs::remove_dir_all(root).unwrap();
    }
}
