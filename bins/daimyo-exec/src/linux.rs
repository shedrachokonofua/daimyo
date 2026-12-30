//! The Linux implementation: Landlock confinement, the file primitives, the
//! script runner, the reaping init and the reset.

use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use landlock::{
    ABI, Access, AccessFs, CompatLevel, Compatible, Ruleset, RulesetAttr, RulesetCreatedAttr,
    RulesetStatus, Scope, path_beneath_rules,
};

use crate::proto::{GrepMatch, Reply, Request};

/// The Landlock ABI whose rights this policy handles. Newer kernels keep
/// enforcing exactly these; older ones enforce what they support.
const TARGET_ABI: ABI = ABI::V6;

/// At most this many glob candidates are returned.
pub const MAX_GLOB_RESULTS: usize = 100_000;
/// Bytes sniffed for a NUL to call a file binary.
const BINARY_SNIFF: usize = 8 * 1024;
/// Grep skips files larger than this.
const MAX_GREP_FILE: u64 = 64 * 1024 * 1024;

/// What one exec may touch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policy {
    /// The member's work root; read-write unless `read_only`.
    pub work: PathBuf,
    /// Further read-write directories (the volume, temporary directories,
    /// shared caches, `/dev`, `/nix`). Missing ones are skipped.
    pub rw: Vec<PathBuf>,
    /// The work root is read-only for this exec.
    pub read_only: bool,
}

impl Policy {
    /// Applies the policy to this process and everything it starts:
    /// `no_new_privs`, then a Landlock domain with read and execute on the
    /// whole filesystem and every right beneath the read-write paths, and
    /// abstract UNIX sockets scoped where the kernel supports it.
    ///
    /// Refuses (rather than running unconfined) when the kernel enforces no
    /// Landlock at all.
    pub fn apply(&self) -> Result<RulesetStatus, String> {
        let mut rw: Vec<&Path> = self.rw.iter().map(PathBuf::as_path).collect();
        if !self.read_only {
            rw.push(&self.work);
        }
        let status = Ruleset::default()
            .set_compatibility(CompatLevel::BestEffort)
            .handle_access(AccessFs::from_all(TARGET_ABI))
            .and_then(|r| r.scope(Scope::AbstractUnixSocket))
            .and_then(|r| r.create())
            .and_then(|r| r.add_rules(path_beneath_rules(["/"], AccessFs::from_read(TARGET_ABI))))
            .and_then(|r| r.add_rules(path_beneath_rules(rw, AccessFs::from_all(TARGET_ABI))))
            .and_then(|r| r.restrict_self())
            .map_err(|e| format!("landlock: {e}"))?;
        if status.ruleset == RulesetStatus::NotEnforced {
            return Err(
                "landlock is not available in this kernel; refusing to run unconfined".to_owned(),
            );
        }
        Ok(status.ruleset)
    }
}

/// Whether the running kernel enforces Landlock, and its ABI version.
pub fn landlock_abi() -> Option<i32> {
    // SAFETY: landlock_create_ruleset with a NULL attr, size 0 and
    // LANDLOCK_CREATE_RULESET_VERSION only returns the ABI version.
    let version = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<u8>(),
            0usize,
            1u32, // LANDLOCK_CREATE_RULESET_VERSION
        )
    };
    (version > 0).then_some(version as i32)
}

/// `rel` checked as a root-relative path: no absolute path, `..`, `.`, NUL
/// or empty component (the empty string is the root itself).
pub fn check_relative(rel: &str) -> Result<(), String> {
    if rel.contains('\0') || rel.contains('\\') {
        return Err(format!("path {rel:?} holds a NUL or a backslash"));
    }
    if rel.is_empty() {
        return Ok(());
    }
    if rel.starts_with('/') {
        return Err(format!("path {rel:?} is absolute"));
    }
    for part in rel.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(format!("path {rel:?} is not confined to the work root"));
        }
    }
    Ok(())
}

/// The real location of `rel` under `root` (canonical), refusing a path
/// that resolves outside it through a symlink.
///
/// The deepest existing ancestor is canonicalized and must lie beneath the
/// canonical root; missing components below it are appended as text (they
/// cannot be links yet). Landlock stays the backstop against a link swapped
/// in afterwards.
pub fn confine(root: &Path, rel: &str) -> Result<PathBuf, String> {
    check_relative(rel)?;
    let root = root
        .canonicalize()
        .map_err(|e| format!("work root {}: {e}", root.display()))?;
    let mut existing = root.clone();
    let mut rest: Vec<&str> = Vec::new();
    let parts: Vec<&str> = rel.split('/').filter(|p| !p.is_empty()).collect();
    for (i, part) in parts.iter().enumerate() {
        let next = existing.join(part);
        if fs::symlink_metadata(&next).is_ok() {
            existing = next;
        } else {
            rest = parts[i..].to_vec();
            break;
        }
    }
    let mut resolved = existing.canonicalize().map_err(|e| format!("{rel}: {e}"))?;
    if !resolved.starts_with(&root) {
        return Err(format!("path {rel:?} resolves outside the work root"));
    }
    for part in rest {
        resolved.push(part);
    }
    Ok(resolved)
}

/// The root-relative text of a canonical `path` under canonical `root`.
fn relative_text(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .components()
        .filter_map(|c| match c {
            Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Serves one file primitive under `work`.
pub fn serve(work: &Path, req: Request) -> Reply {
    match req {
        Request::Exec { .. }
        | Request::Start { .. }
        | Request::ReadJob { .. }
        | Request::StopJob { .. } => Reply::failed("not a file operation"),
        Request::Read { path, max_bytes } => read(work, &path, max_bytes),
        Request::Write {
            path,
            content,
            expect,
        } => write(work, &path, &content, expect.as_deref()),
        Request::Glob { pattern } => glob(work, &pattern),
        Request::Grep {
            pattern,
            path,
            max_matches,
        } => grep(work, &pattern, &path, max_matches as usize),
    }
}

fn read(work: &Path, rel: &str, max_bytes: u64) -> Reply {
    let full = match confine(work, rel) {
        Ok(full) => full,
        Err(message) => return Reply::failed(message),
    };
    let meta = match fs::metadata(&full) {
        Ok(meta) if meta.is_file() => meta,
        Ok(_) => return Reply::NotFound,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Reply::NotFound,
        Err(e) => return Reply::failed(format!("{rel}: {e}")),
    };
    if meta.len() > max_bytes {
        return Reply::TooLarge { size: meta.len() };
    }
    let mut content = Vec::with_capacity(meta.len() as usize);
    match fs::File::open(&full).and_then(|f| f.take(max_bytes + 1).read_to_end(&mut content)) {
        Ok(_) if content.len() as u64 > max_bytes => Reply::TooLarge {
            size: content.len() as u64,
        },
        Ok(_) => Reply::Content { content },
        Err(e) => Reply::failed(format!("{rel}: {e}")),
    }
}

fn write(work: &Path, rel: &str, content: &[u8], expect: Option<&[u8]>) -> Reply {
    if rel.is_empty() {
        return Reply::failed("cannot write the work root itself");
    }
    let full = match confine(work, rel) {
        Ok(full) => full,
        Err(message) => return Reply::failed(message),
    };
    if let Some(expect) = expect {
        return write_expecting(rel, &full, content, expect);
    }
    if let Some(parent) = full.parent()
        && let Err(e) = fs::create_dir_all(parent)
    {
        return Reply::failed(format!("{rel}: {e}"));
    }
    // A parent created just now could not have been a link, but one that
    // existed was checked by `confine`; recheck after creating.
    if let Err(message) = confine(work, rel) {
        return Reply::failed(message);
    }
    if fs::symlink_metadata(&full).is_ok_and(|m| m.file_type().is_symlink()) {
        return Reply::failed(format!("{rel} is a symbolic link"));
    }
    // Write beside and rename, so readers never see half a file; keep an
    // existing file's mode.
    let mode = fs::metadata(&full).map(|m| m.permissions().mode()).ok();
    let name = full
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let tmp = full.with_file_name(format!(".{name}.daimyo-exec.{}", std::process::id()));
    let result = (|| -> io::Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode.unwrap_or(0o644))
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp)?;
        file.write_all(content)?;
        file.sync_data()?;
        if let Some(mode) = mode {
            fs::set_permissions(&tmp, fs::Permissions::from_mode(mode))?;
        }
        fs::rename(&tmp, &full)
    })();
    match result {
        Ok(()) => Reply::Written,
        Err(e) => {
            let _ = fs::remove_file(&tmp);
            Reply::failed(format!("{rel}: {e}"))
        }
    }
}

/// Compare-and-write: under an exclusive lock on the file itself, write
/// only if it holds exactly `expect`. The write is in place so that every
/// conditional writer locks the same inode.
fn write_expecting(rel: &str, full: &Path, content: &[u8], expect: &[u8]) -> Reply {
    let mut file = match fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(full)
    {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Reply::Conflict,
        Err(e) => return Reply::failed(format!("{rel}: {e}")),
    };
    use std::os::fd::AsRawFd;
    // SAFETY: flock on an owned, open descriptor.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Reply::failed(format!("{rel}: lock: {}", io::Error::last_os_error()));
    }
    let mut current = Vec::new();
    if let Err(e) = file.read_to_end(&mut current) {
        return Reply::failed(format!("{rel}: {e}"));
    }
    if current != expect {
        return Reply::Conflict;
    }
    use std::io::Seek;
    let result = (|| -> io::Result<()> {
        file.seek(io::SeekFrom::Start(0))?;
        file.write_all(content)?;
        file.set_len(content.len() as u64)?;
        file.sync_data()
    })();
    match result {
        Ok(()) => Reply::Written,
        Err(e) => Reply::failed(format!("{rel}: {e}")),
    }
}

/// The directory a glob pattern's literal prefix names.
fn literal_prefix(pattern: &str) -> String {
    let mut parts = Vec::new();
    let segments: Vec<&str> = pattern.split('/').collect();
    for (i, part) in segments.iter().enumerate() {
        // The last segment names files, never the directory to walk.
        if i + 1 == segments.len() || part.contains(['*', '?', '[', ']', '{', '}']) {
            break;
        }
        if part.is_empty() || *part == "." || *part == ".." {
            break;
        }
        parts.push(*part);
    }
    parts.join("/")
}

fn glob(work: &Path, pattern: &str) -> Reply {
    let matcher = match ::glob::Pattern::new(pattern) {
        Ok(matcher) => matcher,
        Err(e) => return Reply::failed(format!("invalid glob pattern: {e}")),
    };
    let root = match work.canonicalize() {
        Ok(root) => root,
        Err(e) => return Reply::failed(format!("work root: {e}")),
    };
    let start = match confine(&root, &literal_prefix(pattern)) {
        Ok(start) => start,
        Err(message) => return Reply::failed(message),
    };
    let mut paths = Vec::new();
    let mut truncated = false;
    let mut dirs = vec![start];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file() {
                let rel = relative_text(&root, &entry.path());
                if matcher.matches(&rel) {
                    if paths.len() == MAX_GLOB_RESULTS {
                        truncated = true;
                        break;
                    }
                    paths.push(rel);
                }
            }
        }
        if truncated {
            break;
        }
    }
    paths.sort();
    Reply::Paths { paths, truncated }
}

fn grep(work: &Path, pattern: &str, rel: &str, max_matches: usize) -> Reply {
    let re = match regex::Regex::new(pattern) {
        Ok(re) => re,
        Err(e) => return Reply::failed(format!("invalid regex pattern '{pattern}': {e}")),
    };
    let root = match work.canonicalize() {
        Ok(root) => root,
        Err(e) => return Reply::failed(format!("work root: {e}")),
    };
    let target = match confine(&root, rel) {
        Ok(target) => target,
        Err(message) => return Reply::failed(message),
    };
    let mut files = Vec::new();
    match fs::metadata(&target) {
        Ok(meta) if meta.is_file() => files.push(target),
        Ok(meta) if meta.is_dir() => files_under(&target, &mut files),
        Ok(_) => return Reply::failed(format!("{rel} is neither a file nor a directory")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Reply::failed(format!("{rel}: no such file or directory"));
        }
        Err(e) => return Reply::failed(format!("{rel}: {e}")),
    }
    let mut files: Vec<(String, PathBuf)> = files
        .into_iter()
        .map(|f| (relative_text(&root, &f), f))
        .collect();
    files.sort();
    let mut matches = Vec::new();
    'files: for (rel, file) in files {
        if fs::metadata(&file).is_ok_and(|m| m.len() > MAX_GREP_FILE) {
            continue;
        }
        let Ok(bytes) = fs::read(&file) else {
            continue;
        };
        if bytes[..bytes.len().min(BINARY_SNIFF)].contains(&0) {
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        for (i, line) in text.lines().enumerate() {
            if re.is_match(line) {
                if matches.len() == max_matches {
                    break 'files;
                }
                matches.push(GrepMatch {
                    path: rel.clone(),
                    line: i as u64 + 1,
                    text: line.to_owned(),
                });
            }
        }
    }
    Reply::Matches { matches }
}

/// Regular files under `dir`, not following links, skipping `.git`.
fn files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                if entry.file_name() != ".git" {
                    dirs.push(entry.path());
                }
            } else if kind.is_file() {
                out.push(entry.path());
            }
        }
    }
}

/// The nearest directory from `cwd` up to `work` holding `flake.nix`.
pub fn find_flake(work: &Path, cwd: &Path) -> Option<PathBuf> {
    let mut dir = cwd.to_path_buf();
    loop {
        if dir.join("flake.nix").is_file() {
            return Some(dir);
        }
        if dir == work || !dir.pop() || !dir.starts_with(work) {
            return None;
        }
    }
}

/// The bash to run scripts with: the first of the usual locations, then
/// `bash` on `PATH`, then `sh`.
pub fn shell_program() -> OsString {
    for candidate in ["/bin/bash", "/usr/bin/bash", "/usr/local/bin/bash"] {
        if Path::new(candidate).is_file() {
            return candidate.into();
        }
    }
    if let Some(path) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join("bash");
            if candidate.is_file() {
                return candidate.into_os_string();
            }
        }
    }
    "sh".into()
}

/// How a script ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It exited with this code.
    Exited(i32),
    /// A signal killed it.
    Signaled(i32),
    /// It ran past its timeout and was killed.
    TimedOut,
}

/// Runs `argv` in its own session and process group with inherited stdio,
/// waits up to `timeout`, then kills the whole group: background jobs do
/// not outlive the call, and a timed-out script dies with its children.
pub fn run_grouped(argv: &[OsString], cwd: &Path, timeout: Duration) -> io::Result<Outcome> {
    let mut command = Command::new(&argv[0]);
    command.args(&argv[1..]).current_dir(cwd);
    for (k, v) in crate::missing_default_git_env(|k| std::env::var_os(k).is_some(), &[]) {
        command.env(k, v);
    }
    // SAFETY: setsid is async-signal-safe.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command.spawn()?;
    let group = child.id() as libc::pid_t;
    let deadline = Instant::now() + timeout;
    let outcome = loop {
        if let Some(status) = child.try_wait()? {
            break match status.code() {
                Some(code) => Outcome::Exited(code),
                None => Outcome::Signaled(status.signal().unwrap_or(0)),
            };
        }
        if Instant::now() >= deadline {
            kill_group(group);
            let _ = child.wait();
            break Outcome::TimedOut;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    kill_group(group);
    Ok(outcome)
}

fn kill_group(group: libc::pid_t) {
    // SAFETY: a negative pid addresses the process group; ESRCH is fine.
    unsafe {
        libc::kill(-group, libc::SIGKILL);
    }
}

/// PID 1 of a member container: reaps every child, exits 0 on `SIGTERM` or
/// `SIGINT`, never on anything else.
pub fn init() -> ! {
    // SAFETY: plain signal-mask manipulation and waits on this process.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGCHLD);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigprocmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        let timeout = libc::timespec {
            tv_sec: 1,
            tv_nsec: 0,
        };
        loop {
            let signal = libc::sigtimedwait(&set, std::ptr::null_mut(), &timeout);
            if signal == libc::SIGTERM || signal == libc::SIGINT {
                libc::_exit(0);
            }
            let mut status = 0;
            while libc::waitpid(-1, &mut status, libc::WNOHANG) > 0 {}
        }
    }
}

/// Copies this executable to `dest` (mode 0555) through a rename.
pub fn install(dest: &Path) -> io::Result<()> {
    let me = fs::read("/proc/self/exe")?;
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = dest.with_extension("tmp");
    fs::write(&tmp, me)?;
    fs::set_permissions(&tmp, fs::Permissions::from_mode(0o555))?;
    fs::rename(&tmp, dest)
}

/// Kills every process of the container this process may signal (all but
/// PID 1 and itself), waits for them to go, then empties each of `dirs`
/// (keeping the directories, which are mount points).
pub fn reset(dirs: &[PathBuf]) -> Result<(), String> {
    // SAFETY: kill(-1) skips PID 1 and the caller on Linux.
    unsafe {
        libc::kill(-1, libc::SIGKILL);
    }
    let me = std::process::id();
    let deadline = Instant::now() + Duration::from_secs(10);
    while others_alive(me) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        // SAFETY: as above; late children of the killed tree.
        unsafe {
            libc::kill(-1, libc::SIGKILL);
        }
    }
    let mut problems = Vec::new();
    for dir in dirs {
        if let Err(e) = empty_dir(dir) {
            problems.push(format!("{}: {e}", dir.display()));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

/// Whether any process but PID 1 and `me` is still running (zombies the
/// init has yet to reap do not count).
fn others_alive(me: u32) -> bool {
    let Ok(entries) = fs::read_dir("/proc") else {
        return false;
    };
    entries.flatten().any(|entry| {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            return false;
        };
        if pid == 1 || pid == me {
            return false;
        }
        let stat = fs::read_to_string(entry.path().join("stat")).unwrap_or_default();
        // The state follows the parenthesized command name.
        let state = stat.rsplit_once(')').map(|(_, rest)| rest.trim_start());
        !matches!(state.and_then(|s| s.chars().next()), Some('Z') | None)
    })
}

/// Removes everything inside `dir`, making read-only directories writable
/// first so a member cannot pin files past its release.
pub fn empty_dir(dir: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut first_error = None;
    for entry in entries.flatten() {
        let path = entry.path();
        let result = match entry.file_type() {
            Ok(kind) if kind.is_dir() => {
                make_writable(&path);
                fs::remove_dir_all(&path)
            }
            _ => fs::remove_file(&path),
        };
        if let Err(e) = result
            && e.kind() != io::ErrorKind::NotFound
        {
            first_error.get_or_insert(e);
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn make_writable(dir: &Path) {
    let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|k| k.is_dir()) {
                make_writable(&entry.path());
            }
        }
    }
}
