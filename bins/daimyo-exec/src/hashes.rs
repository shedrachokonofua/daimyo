//! The file hashes a scan keeps for the next one, so that a save after a
//! command that changed nothing reads no file bodies.
//!
//! A scan always lists every directory and stats every file. Only the hash
//! of a file may come from the last scan, and only when the file is provably
//! the same: same path, device, inode, size, mode, mtime and ctime. No member
//! can set a ctime, and every write, chmod, rename or link moves it on. What
//! could still hide a change is never kept, so the file is hashed each time:
//!
//! - a ctime too close to the scan ([`settled`]): a later write could get the
//!   same one, or a write that began before could still be copying;
//! - a file some process maps shared: writes through a mapping move the ctime
//!   late.
//!
//! Without a readable record, or when a process hides its mappings, every
//! file is hashed. The record lies beside the work root, where no member
//! command may write, and goes with the volume when the slot is reset.

use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs;
use std::io::{self, BufWriter, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The directory of the records, beside the work root.
const DIR: &str = ".daimyo-hashes";
/// The least age of a ctime that is trusted.
const SETTLE: Duration = Duration::from_secs(2);
/// A write of this many bytes may take a further second.
const WRITE_RATE: u64 = 16 << 20;

/// What identifies one state of one file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    dev: (u32, u32),
    ino: u64,
    size: u64,
    mode: u16,
    mtime: (i64, u32),
    ctime: (i64, u32),
}

impl Stamp {
    /// The stamp of the file at `path`, not following a link, from the
    /// filesystem itself rather than the attributes this kernel remembers
    /// (a Kata guest's volumes are served by the node).
    pub fn of(path: &Path) -> io::Result<Self> {
        let path = CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: statx is plain data; `path` is a C string and `stat` a
        // valid place for the answer.
        let stat = unsafe {
            let mut stat: libc::statx = std::mem::zeroed();
            if libc::statx(
                libc::AT_FDCWD,
                path.as_ptr(),
                libc::AT_SYMLINK_NOFOLLOW | libc::AT_STATX_FORCE_SYNC,
                libc::STATX_BASIC_STATS,
                &mut stat,
            ) != 0
            {
                return Err(io::Error::last_os_error());
            }
            stat
        };
        if stat.stx_mask & libc::STATX_BASIC_STATS != libc::STATX_BASIC_STATS {
            return Err(io::Error::other("the filesystem keeps no full stat"));
        }
        Ok(Self {
            dev: (stat.stx_dev_major, stat.stx_dev_minor),
            ino: stat.stx_ino,
            size: stat.stx_size,
            mode: stat.stx_mode,
            mtime: (stat.stx_mtime.tv_sec, stat.stx_mtime.tv_nsec),
            ctime: (stat.stx_ctime.tv_sec, stat.stx_ctime.tv_nsec),
        })
    }
}

/// Whether nothing can still change a file stamped `ctime` without moving
/// it, seen from `now` on the same clock.
fn settled(ctime: (i64, u32), size: u64, now: (i64, u32)) -> bool {
    let nanos = |(secs, nanos): (i64, u32)| i128::from(secs) * 1_000_000_000 + i128::from(nanos);
    let wait = SETTLE + Duration::from_secs(size / WRITE_RATE);
    nanos(now) - nanos(ctime) > wait.as_nanos().try_into().unwrap_or(i128::MAX)
}

/// The inodes of every file a process of this container maps shared, or
/// `None` when a process does not show its mappings.
fn mapped() -> Option<HashSet<u64>> {
    let mut inodes = HashSet::new();
    for entry in fs::read_dir("/proc").ok()? {
        let entry = entry.ok()?;
        if !entry.file_name().as_bytes().iter().all(u8::is_ascii_digit) {
            continue;
        }
        let gone = |e: &io::Error| {
            e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ESRCH)
        };
        let mut maps = match fs::read_to_string(entry.path().join("maps")) {
            Ok(maps) => maps,
            Err(e) if gone(&e) => continue,
            Err(_) => return None,
        };
        // The first thread may have ended while others still run.
        if maps.is_empty() {
            let Ok(tasks) = fs::read_dir(entry.path().join("task")) else {
                continue;
            };
            for task in tasks.flatten() {
                match fs::read_to_string(task.path().join("maps")) {
                    Ok(more) => maps.push_str(&more),
                    Err(e) if gone(&e) => {}
                    Err(_) => return None,
                }
            }
        }
        // address perms offset dev inode path
        for line in maps.lines() {
            let mut fields = line.split_ascii_whitespace();
            if fields.nth(1).is_some_and(|perms| perms.ends_with('s')) {
                inodes.insert(fields.nth(2)?.parse().ok()?);
            }
        }
    }
    Some(inodes)
}

/// The hashes known for one scanned directory.
pub struct Hashes {
    file: PathBuf,
    new: fs::File,
    now: (i64, u32),
    mapped: HashSet<u64>,
    last: HashMap<String, (Stamp, String)>,
    next: HashMap<String, (Stamp, String)>,
}

impl Hashes {
    /// Where the records of `work` lie.
    pub fn dir(work: &Path) -> Option<PathBuf> {
        Some(work.parent()?.join(DIR))
    }

    /// The hashes the last scan of `root` under `work` kept. `None` when
    /// they cannot be trusted or kept, so every file is hashed.
    ///
    /// Call this before confinement (which hides other processes) and before
    /// the scan: what is written or mapped later has a newer ctime.
    pub fn open(work: &Path, root: &str) -> Option<Self> {
        let dir = Self::dir(work)?;
        fs::create_dir_all(&dir).ok()?;
        let name: String = Sha256::digest(root.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let file = dir.join(name);
        let new_path = file.with_extension("new");
        let _ = fs::remove_file(&new_path);
        let new = fs::File::create_new(&new_path).ok()?;
        // The time of the filesystem that stamps the files.
        let now = Stamp::of(&new_path).ok()?.ctime;
        let mapped = mapped()?;
        let last = fs::read(&file)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        Some(Self {
            file,
            new,
            now,
            mapped,
            last,
            next: HashMap::new(),
        })
    }

    /// The hash of the file at `path`, scanned as `rel`: the known one, or
    /// what `hash` reads.
    pub fn of(
        &mut self,
        rel: &str,
        path: &Path,
        hash: impl FnOnce(&Path) -> io::Result<String>,
    ) -> io::Result<String> {
        let Ok(before) = Stamp::of(path) else {
            return hash(path);
        };
        if self.mapped.contains(&before.ino) {
            return hash(path);
        }
        if let Some((stamp, known)) = self.last.remove(rel)
            && stamp == before
        {
            self.next.insert(rel.to_owned(), (stamp, known.clone()));
            return Ok(known);
        }
        let sha256 = hash(path)?;
        if settled(before.ctime, before.size, self.now)
            && Stamp::of(path).is_ok_and(|after| after == before)
        {
            self.next.insert(rel.to_owned(), (before, sha256.clone()));
        }
        Ok(sha256)
    }

    /// Keeps the hashes of a finished scan. A failure leaves the last record,
    /// whose stamps still prove what they say.
    pub fn keep(self) {
        let write = || {
            let mut out = BufWriter::new(&self.new);
            serde_json::to_writer(&mut out, &self.next)?;
            out.flush()?;
            fs::rename(self.file.with_extension("new"), &self.file)
        };
        let _: io::Result<()> = write();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_recent_ctime_is_not_settled() {
        let now = (1_000, 500);
        assert!(settled((997, 0), 0, now));
        assert!(!settled((999, 0), 0, now));
        assert!(!settled((998, 500), 0, now), "exactly the limit");
        // A large write may still run.
        assert!(!settled((900, 0), 2 << 30, now));
        assert!(settled((800, 0), 2 << 30, now));
        // A clock that went back proves nothing.
        assert!(!settled((1_001, 0), 0, now));
    }
}
