//! A run's workspace from outside: the session file routes (§11a.5) and the
//! sidecar subcommands the engine execs (`snapshot`, §11a.2).
//!
//! The guest writes the workspace, symlinks included, and one runner serves
//! many runs, so every host-side access resolves its path *beneath* the
//! workspace with `cap-primitives` (the openat-based resolution wasmtime's
//! own WASI filesystem uses): a link that points outside `/work` fails
//! instead of reaching another run's files or the runner's own.

use std::fs::File;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

use cap_primitives::fs::{DirOptions, FollowSymlinks, OpenOptions};
use chrono::{DateTime, Utc};
use daimyo_archive::MAX_WORKSPACE_BYTES;
use daimyo_sidecar::snapshot::SnapshotResult;
use serde::Serialize;

use crate::run::Run;

/// Why a file operation failed, as the API answers it.
#[derive(Debug, thiserror::Error)]
pub enum FileError {
    /// Nothing at the path.
    #[error("{0} does not exist")]
    NotFound(String),
    /// A directory where a file is required, or the reverse; or a bad path.
    #[error("{0}")]
    Invalid(String),
    /// The filesystem failed.
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

/// One listing entry: the serde shape of the engine's `WorkspaceEntry`.
#[derive(Debug, Serialize)]
pub struct Entry {
    /// Workspace-relative path.
    pub path: String,
    /// `file`, `dir` or `symlink`.
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// Size in bytes; 0 for a directory.
    pub size: u64,
    /// Last modification time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified: Option<DateTime<Utc>>,
    /// A symlink's target.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// A workspace-relative path: no root, no `..`; `.` segments dropped.
pub fn relative_path(relative: &str) -> Result<PathBuf, FileError> {
    let mut out = PathBuf::new();
    for component in Path::new(relative).components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            _ => {
                return Err(FileError::Invalid(format!(
                    "path {relative:?} leaves the workspace"
                )));
            }
        }
    }
    Ok(out)
}

/// The workspace root, opened: every access below starts from this handle.
pub fn open_root(work: &Path) -> std::io::Result<File> {
    File::open(work)
}

/// Maps "no such entry" to [`FileError::NotFound`] and a resolution that
/// would leave the workspace to [`FileError::Invalid`].
pub(crate) fn beneath_error(shown: &str, error: std::io::Error) -> FileError {
    match error.kind() {
        std::io::ErrorKind::NotFound => FileError::NotFound(shown.to_owned()),
        std::io::ErrorKind::PermissionDenied => {
            FileError::Invalid(format!("{shown} resolves outside the workspace"))
        }
        _ => FileError::Io(error),
    }
}

/// Reads a regular file beneath `root`.
pub fn read_beneath(root: &File, relative: &Path, shown: &str) -> Result<Vec<u8>, FileError> {
    let mut file = cap_primitives::fs::open(root, relative, OpenOptions::new().read(true))
        .map_err(|error| beneath_error(shown, error))?;
    if !file.metadata()?.is_file() {
        return Err(FileError::Invalid(format!("{shown} is not a regular file")));
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Creates every component of `relative` beneath `root` and verifies none is a
/// symlink or non-directory.
pub fn ensure_dir_beneath(root: &File, relative: &Path) -> Result<(), FileError> {
    let shown = relative.display().to_string();
    let mut prefix = PathBuf::new();
    for part in relative.components() {
        match part {
            Component::Normal(seg) => {
                prefix.push(seg);
                match cap_primitives::fs::create_dir(root, &prefix, &DirOptions::new()) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(beneath_error(&shown, error)),
                }
                let meta = cap_primitives::fs::stat(root, &prefix, FollowSymlinks::No)
                    .map_err(|error| beneath_error(&shown, error))?;
                if meta.is_symlink() {
                    return Err(FileError::Invalid(format!(
                        "{} is a symlink",
                        prefix.display()
                    )));
                }
                if !meta.is_dir() {
                    return Err(FileError::Invalid(format!(
                        "{} is not a directory",
                        prefix.display()
                    )));
                }
            }
            Component::CurDir => {}
            _ => {
                return Err(FileError::Invalid(format!(
                    "path {shown:?} leaves the workspace"
                )));
            }
        }
    }
    Ok(())
}

/// Atomically writes a regular file beneath `root` without following symlinks
/// on any parent directory or on the target file itself.
pub fn write_atomic_beneath(
    root: &File,
    relative: &Path,
    contents: &[u8],
) -> Result<(), FileError> {
    let shown = relative.display().to_string();
    let Some(name) = relative.file_name() else {
        return Err(FileError::Invalid("a file path is required".to_owned()));
    };
    let mut parent = PathBuf::new();
    if let Some(dirs) = relative.parent()
        && !dirs.as_os_str().is_empty()
    {
        ensure_dir_beneath(root, dirs)?;
        for part in dirs.components() {
            if let Component::Normal(seg) = part {
                parent.push(seg);
            }
        }
    }
    let dir = cap_primitives::fs::open_dir(root, dot(&parent))
        .map_err(|error| beneath_error(&shown, error))?;
    // Refuse replacing a guest-planted symlink at the target path.
    match cap_primitives::fs::stat(&dir, Path::new(name), FollowSymlinks::No) {
        Ok(meta) if meta.is_symlink() => {
            return Err(FileError::Invalid(format!("{shown} is a symlink")));
        }
        Ok(meta) if meta.is_dir() => {
            return Err(FileError::Invalid(format!("{shown} is a directory")));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(beneath_error(&shown, error)),
    }
    let tmp_name = PathBuf::from(format!(
        ".{}.{}.tmp",
        name.to_string_lossy(),
        ulid::Ulid::generate()
    ));
    let mut file = cap_primitives::fs::open(
        &dir,
        &tmp_name,
        OpenOptions::new().write(true).create_new(true),
    )
    .map_err(|error| beneath_error(&shown, error))?;
    if let Err(error) = file.write_all(contents).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = cap_primitives::fs::remove_file(&dir, &tmp_name);
        return Err(FileError::Io(error));
    }
    drop(file);
    if let Err(error) = cap_primitives::fs::rename(&dir, &tmp_name, &dir, Path::new(name)) {
        let _ = cap_primitives::fs::remove_file(&dir, &tmp_name);
        return Err(beneath_error(&shown, error));
    }
    Ok(())
}

/// Writes a file beneath `root`, creating its parent directories there.
pub fn write_beneath(root: &File, relative: &Path, contents: &[u8]) -> Result<(), FileError> {
    let shown = relative.display().to_string();
    let Some(name) = relative.file_name() else {
        return Err(FileError::Invalid("a file path is required".to_owned()));
    };
    let mut parent = PathBuf::new();
    if let Some(dirs) = relative.parent() {
        for part in dirs.components() {
            parent.push(part);
            match cap_primitives::fs::create_dir(root, &parent, &DirOptions::new()) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(beneath_error(&shown, error)),
            }
        }
    }
    let dir = cap_primitives::fs::open_dir(root, dot(&parent))
        .map_err(|error| beneath_error(&shown, error))?;
    let mut file = cap_primitives::fs::open(
        &dir,
        Path::new(name),
        OpenOptions::new().write(true).create(true).truncate(true),
    )
    .map_err(|error| beneath_error(&shown, error))?;
    file.write_all(contents)?;
    Ok(())
}

/// Refuses `relative` when any existing component of it is a symlink: a
/// download through the sidecar's path-based fetch must not follow one.
pub fn no_symlinks(root: &File, relative: &Path) -> Result<(), FileError> {
    let mut prefix = PathBuf::new();
    for part in relative.components() {
        prefix.push(part);
        match cap_primitives::fs::stat(root, &prefix, FollowSymlinks::No) {
            Ok(meta) if meta.is_symlink() => {
                return Err(FileError::Invalid(format!(
                    "{} is a symlink",
                    prefix.display()
                )));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(FileError::Io(error)),
        }
    }
    Ok(())
}

/// Reads one regular file.
pub async fn read(run: &Run, relative: &str) -> Result<Vec<u8>, FileError> {
    let path = relative_path(relative)?;
    let work = run.dirs.work.clone();
    let shown = relative.to_owned();
    blocking(move || read_beneath(&open_root(&work)?, &path, &shown)).await
}

/// Writes one file, creating its parent directories.
pub async fn write(run: &Run, relative: &str, contents: bytes::Bytes) -> Result<(), FileError> {
    let path = relative_path(relative)?;
    run.mark_workspace_mutated();
    let work = run.dirs.work.clone();
    blocking(move || write_beneath(&open_root(&work)?, &path, &contents)).await
}

/// Lists one directory, or its whole tree with `recursive`.
pub async fn list(
    run: &Run,
    relative: Option<&str>,
    recursive: bool,
) -> Result<Vec<Entry>, FileError> {
    let path = relative_path(relative.unwrap_or("."))?;
    let work = run.dirs.work.clone();
    let shown = relative.unwrap_or(".").to_owned();
    blocking(move || {
        let dir = open_dir(&open_root(&work)?, dot(&path), &shown)?;
        let mut entries = Vec::new();
        walk(&dir, &path, recursive, &mut entries)?;
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(entries)
    })
    .await
}

/// `path`, or `.` for the workspace root itself.
pub(crate) fn dot(path: &Path) -> &Path {
    if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    }
}

/// Fetches file inputs (legacy list or verified file-set envelope) into
/// `work/inputs` (§11c.2, §8.6), refusing any target whose path inside the
/// workspace crosses a symlink.
pub async fn fetch_inputs_payload(
    work: &Path,
    payload: &daimyo_sidecar::inputs::InputsPayload,
) -> Result<(), FileError> {
    let checked_work = work.to_path_buf();
    let targets: Vec<PathBuf> = payload
        .files
        .iter()
        .map(|file| relative_path(&file.path).map(|path| Path::new("inputs").join(path)))
        .collect::<Result<_, _>>()?;
    blocking(move || {
        let root = open_root(&checked_work)?;
        targets
            .iter()
            .try_for_each(|target| no_symlinks(&root, target))
    })
    .await?;
    daimyo_sidecar::inputs::fetch_payload(payload, &work.join("inputs"))
        .await
        .map_err(|error| FileError::Invalid(error.to_string()))
}

/// Fetches file inputs into `work/inputs` (§11c.2), refusing any target
/// whose path inside the workspace crosses a symlink: the sidecar's fetch
/// writes by path, so it must not be pointed at a link the guest made.
pub async fn fetch_inputs(
    work: &Path,
    files: &[daimyo_sidecar::inputs::InputFile],
) -> Result<(), FileError> {
    let payload = daimyo_sidecar::inputs::InputsPayload {
        files: files.to_vec(),
        prune_stale: false,
        prune_slots: Vec::new(),
        verified_slots: Vec::new(),
    };
    fetch_inputs_payload(work, &payload).await
}

/// Opens a directory beneath `root`.
pub(crate) fn open_dir(root: &File, relative: &Path, shown: &str) -> Result<File, FileError> {
    let dir = cap_primitives::fs::open_dir(root, relative).map_err(|error| match error.kind() {
        std::io::ErrorKind::NotADirectory => {
            FileError::Invalid(format!("{shown} is not a directory"))
        }
        _ => beneath_error(shown, error),
    })?;
    Ok(dir)
}

/// Every entry under `dir` (whose workspace path is `prefix`); symlinks are
/// listed, never followed.
fn walk(dir: &File, prefix: &Path, recursive: bool, out: &mut Vec<Entry>) -> Result<(), FileError> {
    for entry in cap_primitives::fs::read_base_dir(dir)? {
        let entry = entry?;
        let name = PathBuf::from(entry.file_name());
        let meta = entry.metadata()?;
        let path = prefix.join(&name);
        let (kind, target) = if meta.is_symlink() {
            let target = cap_primitives::fs::read_link(dir, &name)
                .ok()
                .map(|target| target.to_string_lossy().into_owned());
            ("symlink", target)
        } else if meta.is_dir() {
            ("dir", None)
        } else {
            ("file", None)
        };
        out.push(Entry {
            path: path.to_string_lossy().into_owned(),
            kind,
            size: if meta.is_dir() { 0 } else { meta.len() },
            modified: meta
                .modified()
                .ok()
                .map(|time| DateTime::<Utc>::from(time.into_std())),
            target,
        });
        if recursive && meta.is_dir() {
            walk(&entry.open_dir()?, &path, recursive, out)?;
        }
    }
    Ok(())
}

/// A plain tar of one directory's contents (`tar -c -C <dir> .`); symlinks
/// are archived as links, never followed.
pub async fn archive(run: &Run, relative: Option<&str>) -> Result<Vec<u8>, FileError> {
    let path = relative_path(relative.unwrap_or("."))?;
    let work = run.dirs.work.clone();
    let shown = relative.unwrap_or(".").to_owned();
    blocking(move || {
        let dir = open_dir(&open_root(&work)?, dot(&path), &shown)?;
        let mut builder = tar::Builder::new(Vec::new());
        append_tree(&mut builder, &dir, Path::new("."))?;
        Ok(builder.into_inner()?)
    })
    .await
}

/// Appends all entries under `dir` to `builder`; symlinks are archived as
/// links, never followed.
pub(crate) fn append_tree<W: Write>(
    builder: &mut tar::Builder<W>,
    dir: &File,
    prefix: &Path,
) -> Result<(), FileError> {
    for entry in cap_primitives::fs::read_base_dir(dir)? {
        let entry = entry?;
        let name = PathBuf::from(entry.file_name());
        let meta = entry.metadata()?;
        let path = prefix.join(&name);
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        if let Ok(modified) = meta.modified()
            && let Ok(since) = modified.into_std().duration_since(std::time::UNIX_EPOCH)
        {
            header.set_mtime(since.as_secs());
        }
        if meta.is_symlink() {
            let target = cap_primitives::fs::read_link_contents(dir, &name)?;
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_size(0);
            builder.append_link(&mut header, &path, &target)?;
        } else if meta.is_dir() {
            header.set_entry_type(tar::EntryType::Directory);
            header.set_mode(0o755);
            header.set_size(0);
            builder.append_data(&mut header, &path, std::io::empty())?;
            append_tree(builder, &entry.open_dir()?, &path)?;
        } else if meta.is_file() {
            let file = entry.open()?;
            header.set_entry_type(tar::EntryType::Regular);
            header.set_size(meta.len());
            builder.append_data(&mut header, &path, file.take(meta.len()))?;
        }
    }
    Ok(())
}

/// Runs filesystem work off the async workers.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, FileError> + Send + 'static,
) -> Result<T, FileError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| FileError::Io(std::io::Error::other(error)))?
}

/// What an exec answers: the sidecar subcommand's exit code and output.
#[derive(Debug, Serialize)]
pub struct ExecOutput {
    /// 0 on success.
    pub code: i32,
    /// The result line, for `snapshot` its `SnapshotResult` JSON.
    pub stdout: String,
    /// What failed.
    pub stderr: String,
}

/// Runs one sidecar subcommand against the run (`snapshot --url <PUT>
/// [--dir /workspace]` or `memory-sync`); anything else is refused like an
/// unknown command.
pub async fn exec(run: &Run, args: &[String]) -> ExecOutput {
    let result = match args.first().map(String::as_str) {
        Some("snapshot") => snapshot(run, &args[1..]).await,
        Some("memory-sync") => memory_sync(run).await,
        Some(other) => Err(format!("{other} is not supported by the molecule runner")),
        None => Err("no command".to_owned()),
    };
    match result {
        Ok(stdout) => ExecOutput {
            code: 0,
            stdout,
            stderr: String::new(),
        },
        Err(stderr) => ExecOutput {
            code: 1,
            stdout: String::new(),
            stderr,
        },
    }
}

/// Packs the workspace and PUTs it to the presigned URL, reporting the
/// journal position when it held still throughout (§11a.2).
async fn snapshot(run: &Run, args: &[String]) -> Result<String, String> {
    let mut url = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--url" => url = rest.next().cloned(),
            // The pod's workspace path; a run's workspace is its own directory.
            "--dir" => {
                rest.next();
            }
            other => return Err(format!("unknown snapshot argument {other}")),
        }
    }
    let url: url::Url = url
        .ok_or("snapshot requires --url <presigned URL>")?
        .parse()
        .map_err(|error: url::ParseError| error.to_string())?;
    // Flush any modified attached memory stores before snapshotting /work.
    let _ = run.sync_memory().await;
    let mutation_seq_before = run.workspace_mutation_seq();
    let before = position(run).await;
    let work = run.dirs.work.clone();
    let spool = run.dirs.spool.join("snapshot");
    let packed = tokio::task::spawn_blocking(move || daimyo_sidecar::archive::pack(&work, &spool))
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
    if packed.bytes > MAX_WORKSPACE_BYTES {
        packed.remove();
        return Err(format!(
            "the workspace archive is {} bytes, over the {MAX_WORKSPACE_BYTES} byte limit",
            packed.bytes
        ));
    }
    let uploaded = daimyo_sidecar::snapshot::upload(&url, &packed).await;
    packed.remove();
    uploaded.map_err(|error| error.to_string())?;
    if packed.changed_files.is_empty()
        && let Some(key) = crate::cache::canonical_object_path(&url)
    {
        run.record_snapshot_key(mutation_seq_before, key);
    }
    let after = position(run).await;
    let result = SnapshotResult {
        bytes: packed.bytes,
        sha256: packed.sha256.clone(),
        changed_files: packed.changed_files.len() as u64,
        journal_position: before.filter(|position| after.as_ref() == Some(position)),
    };
    serde_json::to_string(&result).map_err(|error| error.to_string())
}

/// Flushes modified attached memory stores to S3 and reports them to the Daimyo API.
async fn memory_sync(run: &Run) -> Result<String, String> {
    let result = run.sync_memory().await;
    serde_json::to_string(&result).map_err(|error| error.to_string())
}

async fn position(run: &Run) -> Option<daimyo_archive::journal::JournalPosition> {
    match run.journal() {
        Some(journal) => journal.lock().await.committed_position(),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh directory pair: a run's workspace and, beside it, files that
    /// belong to someone else.
    fn scratch(name: &str) -> (PathBuf, PathBuf) {
        let base = std::env::temp_dir().join(format!(
            "daimyo-molecule-files-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let work = base.join("work");
        let outside = base.join("other-run");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret"), b"another run's file").unwrap();
        (work, outside)
    }

    #[test]
    fn a_guest_symlink_cannot_lead_host_access_out_of_the_workspace() {
        let (work, outside) = scratch("escape");
        // What a guest can do with `ln -s`: a relative and an absolute link
        // out of its workspace.
        std::os::unix::fs::symlink("../other-run", work.join("rel")).unwrap();
        std::os::unix::fs::symlink(&outside, work.join("abs")).unwrap();
        std::os::unix::fs::symlink(&outside, work.join(".daimyo")).unwrap();
        let root = open_root(&work).unwrap();

        for link in ["rel/secret", "abs/secret"] {
            let read = read_beneath(&root, Path::new(link), link);
            assert!(
                matches!(read, Err(FileError::Invalid(_))),
                "{link} must not be read: {read:?}"
            );
        }
        let write = write_beneath(&root, Path::new(".daimyo/molecule/turns/1.bin"), b"x");
        assert!(write.is_err(), "a write through a planted link must fail");
        assert!(
            !outside.join("molecule").exists(),
            "nothing was written outside"
        );
        assert!(no_symlinks(&root, Path::new("abs/inputs/a.txt")).is_err());
        assert!(no_symlinks(&root, Path::new("inputs/a.txt")).is_ok());

        // An inside path still works, and a listing shows links without
        // following them.
        write_beneath(&root, Path::new("notes/a.txt"), b"hi").unwrap();
        assert_eq!(
            read_beneath(&root, Path::new("notes/a.txt"), "a").unwrap(),
            b"hi"
        );
        let mut entries = Vec::new();
        walk(&root, Path::new(""), true, &mut entries).unwrap();
        let abs = entries.iter().find(|entry| entry.path == "abs").unwrap();
        assert_eq!(abs.kind, "symlink");
        assert!(entries.iter().all(|entry| !entry.path.contains("secret")));
    }
}
