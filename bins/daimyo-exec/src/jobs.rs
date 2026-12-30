//! Durable, Landlock-isolated supervised jobs under `/workspace/jobs/<id>/`.
//!
//! Layout for each job directory (outside Landlock's read-write set so the
//! confined script cannot tamper with its own log or outcome):
//! - `meta.json`: command, cwd, policy args, timeout, home, nix flag.
//! - `stdin.bin`: optional stdin bytes, removed once fed to the child.
//! - `output.log`: ordered combined stdout+stderr bytes (bounded at 64 MiB).
//! - `status.json`: atomically replaced [`JobStatus`] (`running | stopping | finished`).
//! - `supervisor.pid`: PID of the detached supervisor process.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::proto::{ExecOutcome, JobRunState, Reply, validate_job_id};
use crate::{Policy, confine, find_flake, shell_program};

/// Maximum bytes retained in a single job's `output.log`.
pub const MAX_JOB_LOG_BYTES: u64 = 64 * 1024 * 1024;
/// Maximum bytes returned by one `read-job` call.
pub const MAX_READ_BYTES: usize = 4 * 1024 * 1024;
/// Maximum long-poll duration honored by `read-job`.
pub const MAX_WAIT_MS: u64 = 30_000;
/// Grace period between `SIGTERM` and `SIGKILL` during `stop-job`.
const STOP_GRACE: Duration = Duration::from_secs(2);

static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_stop_signal(_: libc::c_int) {
    STOP_REQUESTED.store(true, Ordering::SeqCst);
}

/// Persisted metadata needed by `daimyo-exec supervise`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobMeta {
    /// Caller-supplied id.
    pub id: String,
    /// Bash script body.
    pub command: String,
    /// Root-relative cwd.
    pub cwd: String,
    /// Execution timeout in milliseconds.
    pub timeout_ms: u64,
    /// Work root path.
    pub work: PathBuf,
    /// Additional rw directories for Landlock.
    pub rw: Vec<PathBuf>,
    /// Whether work root is read-only.
    pub read_only: bool,
    /// `HOME` directory to set inside the child.
    pub home: Option<PathBuf>,
    /// Whether to wrap in `nix develop` when a `flake.nix` is found.
    pub nix_develop: bool,
    /// Extra environment variables (`key=value` pairs).
    #[serde(default)]
    pub env: Vec<(String, String)>,
}

/// Atomically persisted job status (`status.json`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobStatus {
    /// Job id.
    pub id: String,
    /// Lifecycle state.
    pub state: JobRunState,
    /// Terminal outcome once finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<ExecOutcome>,
    /// Start timestamp (ms since Unix epoch).
    pub started_at_ms: u64,
    /// End timestamp (ms since Unix epoch), once finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
    /// Execution elapsed time in milliseconds.
    pub exec_ms: u64,
    /// Child leader PID (also PGID because of `setsid`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pgid: Option<i32>,
    /// Supervisor PID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_pid: Option<i32>,
    /// Bytes dropped beyond [`MAX_JOB_LOG_BYTES`] (log keeps tail offset info).
    #[serde(default)]
    pub dropped_bytes: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    let mut f = File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_data()?;
    fs::rename(&tmp, path)
}

fn write_status(dir: &Path, status: &JobStatus) -> io::Result<()> {
    let json = serde_json::to_vec(status).map_err(io::Error::other)?;
    write_atomic(&dir.join("status.json"), &json)
}

fn read_status(dir: &Path) -> io::Result<JobStatus> {
    let bytes = fs::read(dir.join("status.json"))?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

fn pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: signal 0 only checks process existence.
    unsafe {
        libc::kill(pid, 0) == 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
}

fn signal_group(pgid: i32, sig: libc::c_int) {
    if pgid > 0 {
        // SAFETY: negative pid targets the process group; ESRCH is harmless.
        unsafe {
            libc::kill(-pgid, sig);
        }
    }
}

/// Sends `sig` to the process group and any direct children reparented to us
/// via `PR_SET_CHILD_SUBREAPER` (catching processes that called `setsid`).
fn signal_group_and_subreaped(pgid: i32, sig: libc::c_int) {
    signal_group(pgid, sig);
    let my_pid = std::process::id() as i32;
    let Ok(entries) = fs::read_dir("/proc") else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Ok(pid) = name.parse::<i32>() else {
            continue;
        };
        if pid <= 1 || pid == my_pid {
            continue;
        }
        let stat_path = entry.path().join("stat");
        let Ok(stat) = fs::read_to_string(stat_path) else {
            continue;
        };
        // Format: pid (comm) state ppid ...
        let Some(after_comm) = stat.rfind(')') else {
            continue;
        };
        let mut fields = stat[after_comm + 1..].split_whitespace();
        let _state = fields.next();
        if let Some(ppid) = fields.next().and_then(|s| s.parse::<i32>().ok())
            && ppid == my_pid
        {
            // SAFETY: signaling our own reparented descendant.
            unsafe {
                libc::kill(pid, sig);
                libc::kill(-pid, sig);
            }
        }
    }
}

/// Starts a job idempotently under `jobs_dir/<id>/` and spawns a detached
/// `daimyo-exec supervise` process so callers can disconnect immediately.
pub fn start_job(jobs_dir: &Path, meta: JobMeta, stdin: &[u8]) -> Reply {
    if let Err(msg) = validate_job_id(&meta.id) {
        return Reply::failed(msg);
    }
    let dir = jobs_dir.join(&meta.id);
    if dir.join("status.json").is_file() {
        return match read_status(&dir) {
            Ok(status) => Reply::JobStarted {
                id: status.id,
                state: status.state,
                queue_ms: 0,
                restore_ms: 0,
                timeout_clamped: false,
                effective_timeout_ms: Some(meta.timeout_ms),
            },
            Err(e) => Reply::failed(format!("reading existing job {}: {e}", meta.id)),
        };
    }
    if let Err(e) = fs::create_dir_all(&dir) {
        return Reply::failed(format!("create job dir {}: {e}", dir.display()));
    }
    let meta_bytes = match serde_json::to_vec(&meta) {
        Ok(b) => b,
        Err(e) => return Reply::failed(format!("serialize meta: {e}")),
    };
    if let Err(e) = write_atomic(&dir.join("meta.json"), &meta_bytes) {
        return Reply::failed(format!("write meta: {e}"));
    }
    if !stdin.is_empty()
        && let Err(e) = write_atomic(&dir.join("stdin.bin"), stdin)
    {
        return Reply::failed(format!("write stdin: {e}"));
    }
    if let Err(e) = File::create(dir.join("output.log")) {
        return Reply::failed(format!("create output.log: {e}"));
    }
    let initial = JobStatus {
        id: meta.id.clone(),
        state: JobRunState::Running,
        outcome: None,
        started_at_ms: now_ms(),
        finished_at_ms: None,
        exec_ms: 0,
        pgid: None,
        supervisor_pid: None,
        dropped_bytes: 0,
    };
    if let Err(e) = write_status(&dir, &initial) {
        return Reply::failed(format!("write initial status: {e}"));
    }

    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("daimyo-exec"));
    let mut cmd = Command::new(exe);
    cmd.arg("supervise")
        .arg("--job-dir")
        .arg(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: setsid is async-signal-safe and detaches the supervisor from the
    // pods/exec session so closing the exec stream never kills the job.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    match cmd.spawn() {
        Ok(child) => {
            let mut st = initial;
            st.supervisor_pid = Some(child.id() as i32);
            let _ = write_atomic(
                &dir.join("supervisor.pid"),
                child.id().to_string().as_bytes(),
            );
            let _ = write_status(&dir, &st);
            Reply::JobStarted {
                id: meta.id,
                state: JobRunState::Running,
                queue_ms: 0,
                restore_ms: 0,
                timeout_clamped: false,
                effective_timeout_ms: Some(meta.timeout_ms),
            }
        }
        Err(e) => {
            let finished = JobStatus {
                state: JobRunState::Finished,
                outcome: Some(ExecOutcome::NotStarted(format!("spawn supervisor: {e}"))),
                finished_at_ms: Some(now_ms()),
                ..initial
            };
            let _ = write_status(&dir, &finished);
            Reply::failed(format!("spawn supervisor: {e}"))
        }
    }
}

/// Runs inside the detached supervisor process.
pub fn supervise(job_dir: &Path) -> io::Result<()> {
    // SAFETY: PR_SET_CHILD_SUBREAPER reparents orphaned grandchildren (including
    // `setsid` escapes) to us so stop/timeout can clean up the whole tree.
    unsafe {
        libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0);
        libc::signal(libc::SIGTERM, handle_stop_signal as *const () as usize);
        libc::signal(libc::SIGINT, handle_stop_signal as *const () as usize);
    }

    let started = Instant::now();
    let started_at_ms = now_ms();
    let meta: JobMeta =
        serde_json::from_slice(&fs::read(job_dir.join("meta.json"))?).map_err(io::Error::other)?;
    let my_pid = std::process::id() as i32;
    let _ = write_atomic(
        &job_dir.join("supervisor.pid"),
        my_pid.to_string().as_bytes(),
    );

    let fail_not_started = |reason: String| -> io::Result<()> {
        let status = JobStatus {
            id: meta.id.clone(),
            state: JobRunState::Finished,
            outcome: Some(ExecOutcome::NotStarted(reason)),
            started_at_ms,
            finished_at_ms: Some(now_ms()),
            exec_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            pgid: None,
            supervisor_pid: Some(my_pid),
            dropped_bytes: 0,
        };
        write_status(job_dir, &status)
    };

    if let Err(e) = fs::create_dir_all(&meta.work) {
        return fail_not_started(format!("work dir {}: {e}", meta.work.display()));
    }
    if let Some(home) = &meta.home
        && let Err(e) = fs::create_dir_all(home)
    {
        return fail_not_started(format!("home dir {}: {e}", home.display()));
    }
    let cwd = match confine(&meta.work, &meta.cwd) {
        Ok(c) if c.is_dir() => c,
        Ok(_) => {
            return fail_not_started(format!("working directory {:?} does not exist", meta.cwd));
        }
        Err(e) => return fail_not_started(e),
    };

    let policy = Policy {
        work: meta.work.clone(),
        rw: meta.rw.clone(),
        read_only: meta.read_only,
    };
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("daimyo-exec"));
    let mut cmd = Command::new(exe);
    cmd.arg("_run").arg("--work").arg(&meta.work);
    for dir in &policy.rw {
        cmd.arg("--rw").arg(dir);
    }
    if policy.read_only {
        cmd.arg("--read-only");
    }
    if let Some(home) = &meta.home {
        cmd.arg("--home").arg(home);
    }
    if !meta.cwd.is_empty() {
        cmd.arg("--cwd").arg(&meta.cwd);
    }
    if meta.nix_develop {
        cmd.arg("--nix-develop");
    }
    cmd.arg("--").arg(&meta.command);
    cmd.current_dir(&cwd);
    for (k, v) in crate::missing_default_git_env(|k| std::env::var_os(k).is_some(), &meta.env) {
        cmd.env(k, v);
    }
    for (k, v) in &meta.env {
        cmd.env(k, v);
    }

    let stdin_path = job_dir.join("stdin.bin");
    let stdin_cfg = if stdin_path.is_file() {
        match File::open(&stdin_path) {
            Ok(f) => {
                let _ = fs::remove_file(&stdin_path);
                Stdio::from(f)
            }
            Err(_) => Stdio::null(),
        }
    } else {
        Stdio::null()
    };

    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(job_dir.join("output.log"))?;
    let log_err = log_file.try_clone()?;
    cmd.stdin(stdin_cfg)
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));

    // SAFETY: setsid is async-signal-safe; puts the confined child in its own
    // process group so TERM/KILL hits the entire group cleanly.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return fail_not_started(format!("spawn child: {e}")),
    };
    let pgid = child.id() as i32;
    let mut status = JobStatus {
        id: meta.id.clone(),
        state: JobRunState::Running,
        outcome: None,
        started_at_ms,
        finished_at_ms: None,
        exec_ms: 0,
        pgid: Some(pgid),
        supervisor_pid: Some(my_pid),
        dropped_bytes: 0,
    };
    let _ = write_status(job_dir, &status);

    let timeout = Duration::from_millis(meta.timeout_ms.max(1));
    let deadline = started + timeout;
    let mut stop_sent_at: Option<Instant> = None;
    let outcome = loop {
        if let Some(exit) = child.try_wait()? {
            break match exit.code() {
                Some(crate::EXIT_SETUP) => {
                    let msg = fs::read_to_string(job_dir.join("output.log")).unwrap_or_default();
                    let trimmed = msg.trim();
                    if let Some(reason) = trimmed.strip_prefix("daimyo-exec: ") {
                        ExecOutcome::NotStarted(reason.to_owned())
                    } else {
                        ExecOutcome::Exited(crate::EXIT_SETUP)
                    }
                }
                Some(code) => ExecOutcome::Exited(code),
                None => ExecOutcome::Signaled(exit.signal().unwrap_or(0)),
            };
        }
        if STOP_REQUESTED.load(Ordering::SeqCst) {
            match stop_sent_at {
                None => {
                    status.state = JobRunState::Stopping;
                    let _ = write_status(job_dir, &status);
                    signal_group_and_subreaped(pgid, libc::SIGTERM);
                    stop_sent_at = Some(Instant::now());
                }
                Some(at) if at.elapsed() >= STOP_GRACE => {
                    signal_group_and_subreaped(pgid, libc::SIGKILL);
                    let exit = child.wait()?;
                    break match exit.code() {
                        Some(code) => ExecOutcome::Exited(code),
                        None => ExecOutcome::Signaled(exit.signal().unwrap_or(libc::SIGKILL)),
                    };
                }
                Some(_) => {}
            }
        } else if Instant::now() >= deadline {
            signal_group_and_subreaped(pgid, libc::SIGKILL);
            let _ = child.wait();
            break ExecOutcome::TimedOut;
        }
        if let Ok(m) = fs::metadata(job_dir.join("output.log"))
            && m.len() > MAX_JOB_LOG_BYTES
        {
            status.dropped_bytes = m.len() - MAX_JOB_LOG_BYTES;
        }
        std::thread::sleep(Duration::from_millis(25));
    };

    // Clean up any leftover children/subreaped descendants in the group.
    signal_group_and_subreaped(pgid, libc::SIGKILL);
    let log_len = fs::metadata(job_dir.join("output.log")).map_or(0, |m| m.len());
    status.dropped_bytes = log_len.saturating_sub(MAX_JOB_LOG_BYTES);
    status.state = JobRunState::Finished;
    status.outcome = Some(outcome);
    status.finished_at_ms = Some(now_ms());
    status.exec_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    write_status(job_dir, &status)
}

/// Trampoline run inside the child of `supervise`: applies Landlock *before*
/// exec'ing bash/nix so the script cannot modify `/workspace/jobs`.
pub fn exec_confined(
    policy: &Policy,
    home: Option<&Path>,
    cwd_rel: &str,
    nix_develop: bool,
    script: &OsString,
) -> ! {
    if let Some(home) = home {
        // SAFETY: single-threaded right before exec.
        unsafe { std::env::set_var("HOME", home) };
    }
    for (k, v) in crate::missing_default_git_env(|k| std::env::var_os(k).is_some(), &[]) {
        // SAFETY: single-threaded right before exec.
        unsafe { std::env::set_var(k, v) };
    }
    let cwd = confine(&policy.work, cwd_rel).unwrap_or_else(|e| {
        eprintln!("daimyo-exec: {e}");
        std::process::exit(crate::EXIT_SETUP);
    });
    if !cwd.is_dir() {
        eprintln!(
            "daimyo-exec: working directory {:?} does not exist",
            cwd_rel
        );
        std::process::exit(crate::EXIT_SETUP);
    }
    if let Err(e) = policy.apply() {
        eprintln!("daimyo-exec: {e}");
        std::process::exit(crate::EXIT_SETUP);
    }
    let bash = shell_program();
    let work = policy
        .work
        .canonicalize()
        .unwrap_or_else(|_| policy.work.clone());
    let flake = nix_develop.then(|| find_flake(&work, &cwd)).flatten();
    let argv: Vec<OsString> = match flake {
        Some(flake) => vec![
            "nix".into(),
            "develop".into(),
            flake.into_os_string(),
            "--command".into(),
            bash,
            "-c".into(),
            script.clone(),
        ],
        None => vec![bash, "-c".into(), script.clone()],
    };
    let err = Command::new(&argv[0])
        .args(&argv[1..])
        .current_dir(&cwd)
        .exec();
    eprintln!("daimyo-exec: {:?}: {err}", argv[0]);
    std::process::exit(crate::EXIT_SETUP);
}

/// Reads ordered bytes from `jobs_dir/<id>/output.log` starting at `cursor`,
/// optionally long-polling up to `wait_ms`.
pub fn read_job(jobs_dir: &Path, id: &str, cursor: u64, wait_ms: u64, max_bytes: usize) -> Reply {
    if let Err(msg) = validate_job_id(id) {
        return Reply::failed(msg);
    }
    let dir = jobs_dir.join(id);
    if !dir.join("status.json").is_file() {
        return Reply::NotFound;
    }
    let deadline = Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
    let limit = max_bytes.clamp(1, MAX_READ_BYTES);
    loop {
        let mut status = match read_status(&dir) {
            Ok(s) => s,
            Err(e) => return Reply::failed(format!("read status {id}: {e}")),
        };
        if status.state != JobRunState::Finished
            && let Some(sup_pid) = status.supervisor_pid
            && !pid_alive(sup_pid)
        {
            status.state = JobRunState::Finished;
            status.outcome = Some(ExecOutcome::Lost(
                "job supervisor exited unexpectedly".to_owned(),
            ));
            status.finished_at_ms = Some(now_ms());
            let _ = write_status(&dir, &status);
        }
        let log_path = dir.join("output.log");
        let log_len = fs::metadata(&log_path).map_or(0, |m| m.len());
        if log_len > cursor || status.state == JobRunState::Finished || Instant::now() >= deadline {
            let mut bytes = Vec::new();
            let mut start = cursor.min(log_len);
            let mut dropped_bytes = status.dropped_bytes;
            // If the log grew past MAX_JOB_LOG_BYTES, skip ahead so the caller
            // gets the retained tail rather than reading unbounded history.
            if log_len > MAX_JOB_LOG_BYTES {
                let floor = log_len - MAX_JOB_LOG_BYTES;
                if start < floor {
                    dropped_bytes = dropped_bytes.max(floor);
                    start = floor;
                }
            }
            if start < log_len
                && let Ok(mut f) = File::open(&log_path)
                && f.seek(SeekFrom::Start(start)).is_ok()
            {
                let to_read = (log_len - start).min(limit as u64) as usize;
                bytes.resize(to_read, 0);
                match f.read(&mut bytes) {
                    Ok(n) => bytes.truncate(n),
                    Err(_) => bytes.clear(),
                }
            }
            let next_cursor = start.saturating_add(bytes.len() as u64);
            return Reply::JobChunk {
                id: status.id,
                bytes,
                next_cursor,
                state: status.state,
                outcome: status.outcome,
                exec_ms: status.exec_ms,
                dropped_bytes,
            };
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Stops a started job (`SIGTERM`, grace, then `SIGKILL`).
pub fn stop_job(jobs_dir: &Path, id: &str) -> Reply {
    if let Err(msg) = validate_job_id(id) {
        return Reply::failed(msg);
    }
    let dir = jobs_dir.join(id);
    if !dir.join("status.json").is_file() {
        return Reply::NotFound;
    }
    let mut status = match read_status(&dir) {
        Ok(s) => s,
        Err(e) => return Reply::failed(format!("read status {id}: {e}")),
    };
    if status.state == JobRunState::Finished {
        return Reply::JobStopped {
            id: status.id,
            state: status.state,
            outcome: status.outcome,
        };
    }
    status.state = JobRunState::Stopping;
    let _ = write_status(&dir, &status);

    if let Some(sup_pid) = status.supervisor_pid
        && pid_alive(sup_pid)
    {
        // SAFETY: signaling our job supervisor to perform TERM -> grace -> KILL.
        unsafe {
            libc::kill(sup_pid, libc::SIGTERM);
        }
        let deadline = Instant::now() + STOP_GRACE + Duration::from_secs(1);
        while Instant::now() < deadline {
            if let Ok(latest) = read_status(&dir)
                && latest.state == JobRunState::Finished
            {
                return Reply::JobStopped {
                    id: latest.id,
                    state: latest.state,
                    outcome: latest.outcome,
                };
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        // Supervisor failed to finish in time; hard-kill group and supervisor.
        if let Some(pgid) = status.pgid {
            signal_group(pgid, libc::SIGKILL);
        }
        unsafe {
            libc::kill(sup_pid, libc::SIGKILL);
        }
    } else if let Some(pgid) = status.pgid {
        signal_group(pgid, libc::SIGTERM);
        std::thread::sleep(Duration::from_millis(200));
        signal_group(pgid, libc::SIGKILL);
    }

    let latest = read_status(&dir).unwrap_or(status);
    if latest.state != JobRunState::Finished {
        let finished = JobStatus {
            state: JobRunState::Finished,
            outcome: Some(ExecOutcome::Signaled(libc::SIGKILL)),
            finished_at_ms: Some(now_ms()),
            ..latest
        };
        let _ = write_status(&dir, &finished);
        return Reply::JobStopped {
            id: finished.id,
            state: finished.state,
            outcome: finished.outcome,
        };
    }
    Reply::JobStopped {
        id: latest.id,
        state: latest.state,
        outcome: latest.outcome,
    }
}
