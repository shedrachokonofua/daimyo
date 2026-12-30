//! `daimyo-exec` command line; see the library documentation.

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("daimyo-exec runs only on Linux");
    std::process::exit(daimyo_exec::EXIT_SETUP);
}

#[cfg(target_os = "linux")]
fn main() {
    linux_main::main();
}

#[cfg(target_os = "linux")]
mod linux_main {
    use std::ffi::OsString;
    use std::io::{Read, Write};
    use std::path::PathBuf;
    use std::time::Duration;

    use daimyo_exec::hashes::Hashes;
    use daimyo_exec::proto::{Reply, Request, TargetReply, TargetRequest};
    use daimyo_exec::{EXIT_SETUP, EXIT_SIGNALED, EXIT_TIMED_OUT, Outcome, Policy};

    const USAGE: &str = "usage:
  daimyo-exec install <dest>
  daimyo-exec mark-slot <marker-file> <json>
  daimyo-exec check-slot <marker-file> <json> [<subcommand>...]
  daimyo-exec init
  daimyo-exec probe
  daimyo-exec shell --work <dir> [--rw <dir>]... [--read-only] [--home <dir>]
                    [--cwd <rel>] [--nix-develop] [--timeout-ms <n>] -- <script>
  daimyo-exec op --work <dir> [--rw <dir>]... [--read-only]   (JSON request on stdin)
  daimyo-exec target --work <dir> [--rw <dir>]... [--read-only]   (JSON target request on stdin)
  daimyo-exec start-job --jobs-dir <dir> --work <dir> [--rw <dir>]... [--read-only] [--home <dir>] [--nix-develop]   (JSON Request::Start on stdin)
  daimyo-exec read-job --jobs-dir <dir> --id <id> --cursor <n> [--wait-ms <n>] [--max-bytes <n>]
  daimyo-exec stop-job --jobs-dir <dir> --id <id>
  daimyo-exec supervise --job-dir <dir>
  daimyo-exec reset [--clean <dir>]...";

    fn fail(message: impl std::fmt::Display) -> ! {
        eprintln!("daimyo-exec: {message}");
        std::process::exit(EXIT_SETUP);
    }

    #[derive(Default)]
    struct Args {
        policy: Policy,
        home: Option<PathBuf>,
        cwd: String,
        nix_develop: bool,
        timeout: Option<Duration>,
        jobs_dir: Option<PathBuf>,
        job_dir: Option<PathBuf>,
        job_id: Option<String>,
        cursor: u64,
        wait_ms: u64,
        max_bytes: usize,
        clean: Vec<PathBuf>,
        rest: Vec<OsString>,
    }

    fn parse(mut args: impl Iterator<Item = OsString>) -> Args {
        let mut out = Args::default();
        let value = |args: &mut dyn Iterator<Item = OsString>, flag: &str| {
            args.next()
                .unwrap_or_else(|| fail(format!("{flag} needs a value\n{USAGE}")))
        };
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--work") => out.policy.work = value(&mut args, "--work").into(),
                Some("--rw") => out.policy.rw.push(value(&mut args, "--rw").into()),
                Some("--read-only") => out.policy.read_only = true,
                Some("--home") => out.home = Some(value(&mut args, "--home").into()),
                Some("--cwd") => {
                    out.cwd = value(&mut args, "--cwd")
                        .into_string()
                        .unwrap_or_else(|_| fail("--cwd is not UTF-8"));
                }
                Some("--nix-develop") => out.nix_develop = true,
                Some("--timeout-ms") => {
                    let ms: u64 = value(&mut args, "--timeout-ms")
                        .to_str()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| fail("--timeout-ms is not a number"));
                    out.timeout = Some(Duration::from_millis(ms));
                }
                Some("--jobs-dir") => out.jobs_dir = Some(value(&mut args, "--jobs-dir").into()),
                Some("--job-dir") => out.job_dir = Some(value(&mut args, "--job-dir").into()),
                Some("--id") => {
                    out.job_id = Some(
                        value(&mut args, "--id")
                            .into_string()
                            .unwrap_or_else(|_| fail("--id is not UTF-8")),
                    );
                }
                Some("--cursor") => {
                    out.cursor = value(&mut args, "--cursor")
                        .to_str()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| fail("--cursor is not a number"));
                }
                Some("--wait-ms") => {
                    out.wait_ms = value(&mut args, "--wait-ms")
                        .to_str()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| fail("--wait-ms is not a number"));
                }
                Some("--max-bytes") => {
                    out.max_bytes = value(&mut args, "--max-bytes")
                        .to_str()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| fail("--max-bytes is not a number"));
                }
                Some("--clean") => out.clean.push(value(&mut args, "--clean").into()),
                Some("--") => {
                    out.rest = args.collect();
                    break;
                }
                _ => fail(format!("unexpected argument {arg:?}\n{USAGE}")),
            }
        }
        out
    }

    pub fn main() {
        let mut args = std::env::args_os().skip(1);
        let mut mode = args.next().and_then(|m| m.into_string().ok());
        // Before require_work, job access, or any member code. Only the
        // server supplies this prefix. The write mode never dispatches code.
        if matches!(mode.as_deref(), Some("mark-slot" | "check-slot")) {
            use daimyo_exec::marker;
            let path = PathBuf::from(args.next().unwrap_or_else(|| fail(USAGE)));
            let json = args.next().unwrap_or_else(|| fail(USAGE));
            let expected =
                serde_json::from_slice(json.as_encoded_bytes()).unwrap_or_else(|e| fail(e));
            if mode.as_deref() == Some("mark-slot") {
                if args.next().is_some() {
                    fail(USAGE)
                }
                marker::install(&path, &expected).unwrap_or_else(|e| fail(e));
                return;
            }
            if !marker::matches(&path, &expected).unwrap_or_else(|e| fail(e)) {
                std::process::exit(marker::LOST);
            }
            mode = args.next().and_then(|m| m.into_string().ok());
            match mode.as_deref() {
                None => {
                    println!("present");
                    return;
                }
                Some("archive") => {
                    use std::os::unix::process::CommandExt;
                    fail(std::process::Command::new("tar").args(args).exec());
                }
                _ => {}
            }
        }
        match mode.as_deref() {
            Some("install") => {
                let dest: PathBuf = args.next().unwrap_or_else(|| fail(USAGE)).into();
                if let Err(e) = daimyo_exec::install(&dest) {
                    fail(format!("install {}: {e}", dest.display()));
                }
            }
            Some("init") => daimyo_exec::init(),
            Some("probe") => {
                println!(
                    "{}",
                    serde_json::json!({ "landlockAbi": daimyo_exec::landlock_abi() })
                );
            }
            Some("shell") => shell(parse(args)),
            Some("op") => op(parse(args)),
            Some("target") => target(parse(args)),
            Some("start-job") => start_job_cmd(parse(args)),
            Some("read-job") => read_job_cmd(parse(args)),
            Some("stop-job") => stop_job_cmd(parse(args)),
            Some("supervise") => {
                let args = parse(args);
                let dir = args
                    .job_dir
                    .unwrap_or_else(|| fail(format!("--job-dir is required\n{USAGE}")));
                if let Err(e) = daimyo_exec::jobs::supervise(&dir) {
                    fail(format!("supervise: {e}"));
                }
            }
            Some("_run") => {
                let args = parse(args);
                let [script] = args.rest.as_slice() else {
                    fail("_run takes one script after --");
                };
                daimyo_exec::jobs::exec_confined(
                    &args.policy,
                    args.home.as_deref(),
                    &args.cwd,
                    args.nix_develop,
                    script,
                );
            }
            Some("reset") => {
                let args = parse(args);
                if let Err(e) = daimyo_exec::reset(&args.clean) {
                    fail(format!("reset: {e}"));
                }
            }
            _ => fail(USAGE),
        }
    }

    fn require_work(args: &Args) {
        if args.policy.work.as_os_str().is_empty() {
            fail(format!("--work is required\n{USAGE}"));
        }
        if let Err(e) = std::fs::create_dir_all(&args.policy.work) {
            fail(format!("{}: {e}", args.policy.work.display()));
        }
    }

    fn shell(args: Args) {
        require_work(&args);
        let [script] = args.rest.as_slice() else {
            fail(format!("shell takes exactly one script after --\n{USAGE}"));
        };
        if let Some(home) = &args.home {
            if let Err(e) = std::fs::create_dir_all(home) {
                fail(format!("{}: {e}", home.display()));
            }
            // SAFETY: single-threaded here, before any child starts.
            unsafe { std::env::set_var("HOME", home) };
        }
        let cwd = daimyo_exec::confine(&args.policy.work, &args.cwd).unwrap_or_else(|e| fail(e));
        if !cwd.is_dir() {
            fail(format!("working directory {:?} does not exist", args.cwd));
        }
        if let Err(e) = args.policy.apply() {
            fail(e);
        }
        let bash = daimyo_exec::shell_program();
        let work = args
            .policy
            .work
            .canonicalize()
            .unwrap_or(args.policy.work.clone());
        let flake = args
            .nix_develop
            .then(|| daimyo_exec::find_flake(&work, &cwd))
            .flatten();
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
        let timeout = args.timeout.unwrap_or(Duration::from_secs(600));
        match daimyo_exec::run_grouped(&argv, &cwd, timeout) {
            Ok(Outcome::Exited(code)) => std::process::exit(code),
            Ok(Outcome::Signaled(signal)) => {
                eprintln!("\n{} {signal}", daimyo_exec::SIGNAL_MARKER);
                std::process::exit(EXIT_SIGNALED);
            }
            Ok(Outcome::TimedOut) => {
                eprintln!("\n{}", daimyo_exec::TIMEOUT_MARKER);
                std::process::exit(EXIT_TIMED_OUT);
            }
            Err(e) => fail(format!("{:?}: {e}", argv[0])),
        }
    }

    fn op(args: Args) {
        require_work(&args);
        let mut input = Vec::new();
        if let Err(e) = std::io::stdin().read_to_end(&mut input) {
            fail(format!("stdin: {e}"));
        }
        let reply = match serde_json::from_slice::<Request>(&input) {
            Err(e) => Reply::failed(format!("invalid request: {e}")),
            Ok(Request::Write { .. }) if args.policy.read_only => {
                Reply::failed("the workspace is read-only for this call")
            }
            Ok(req) => match args.policy.apply() {
                Err(e) => Reply::failed(e),
                Ok(_) => daimyo_exec::serve(&args.policy.work, req),
            },
        };
        let mut stdout = std::io::stdout().lock();
        let _ = serde_json::to_writer(&mut stdout, &reply);
        let _ = stdout.write_all(b"\n");
    }

    fn target(args: Args) {
        require_work(&args);
        let mut input = Vec::new();
        if let Err(e) = std::io::stdin().read_to_end(&mut input) {
            fail(format!("stdin: {e}"));
        }
        let failed = |message: String| TargetReply::Failed { message };
        let reply = match serde_json::from_slice::<TargetRequest>(&input) {
            Err(e) => failed(format!("invalid request: {e}")),
            Ok(TargetRequest::Put { .. } | TargetRequest::Remove { .. })
                if args.policy.read_only =>
            {
                failed("the workspace is read-only for this call".to_owned())
            }
            Ok(req) => {
                let mut policy = args.policy;
                let hashes = match &req {
                    TargetRequest::Scan { root, .. } => Hashes::open(&policy.work, root),
                    _ => None,
                };
                // This process runs no member code, and only it may write there.
                policy.rw.extend(Hashes::dir(&policy.work));
                match policy.apply() {
                    Err(e) => failed(e),
                    Ok(_) => daimyo_exec::target::serve(&policy.work, req, hashes),
                }
            }
        };
        let mut stdout = std::io::stdout().lock();
        let _ = serde_json::to_writer(&mut stdout, &reply);
        let _ = stdout.write_all(b"\n");
    }

    fn write_reply(reply: &Reply) {
        let mut stdout = std::io::stdout().lock();
        let _ = serde_json::to_writer(&mut stdout, reply);
        let _ = stdout.write_all(b"\n");
    }

    fn start_job_cmd(args: Args) {
        require_work(&args);
        let jobs_dir = args
            .jobs_dir
            .unwrap_or_else(|| PathBuf::from(daimyo_exec::JOBS_DIR));
        let mut input = Vec::new();
        if let Err(e) = std::io::stdin().read_to_end(&mut input) {
            fail(format!("stdin: {e}"));
        }
        let reply = match serde_json::from_slice::<Request>(&input) {
            Ok(Request::Start {
                id,
                command,
                cwd,
                env,
                stdin,
                timeout_ms,
                read_only,
                ..
            }) => {
                let meta = daimyo_exec::jobs::JobMeta {
                    id,
                    command,
                    cwd,
                    timeout_ms,
                    work: args.policy.work,
                    rw: args.policy.rw,
                    read_only: args.policy.read_only || read_only,
                    home: args.home,
                    nix_develop: args.nix_develop,
                    env,
                };
                daimyo_exec::jobs::start_job(&jobs_dir, meta, &stdin)
            }
            Ok(_) => Reply::failed("start-job expects Request::Start JSON"),
            Err(e) => Reply::failed(format!("invalid start-job request: {e}")),
        };
        write_reply(&reply);
    }

    fn read_job_cmd(args: Args) {
        let jobs_dir = args
            .jobs_dir
            .unwrap_or_else(|| PathBuf::from(daimyo_exec::JOBS_DIR));
        let id = args
            .job_id
            .unwrap_or_else(|| fail(format!("--id is required\n{USAGE}")));
        let max_bytes = if args.max_bytes == 0 {
            64 * 1024
        } else {
            args.max_bytes
        };
        write_reply(&daimyo_exec::jobs::read_job(
            &jobs_dir,
            &id,
            args.cursor,
            args.wait_ms,
            max_bytes,
        ));
    }

    fn stop_job_cmd(args: Args) {
        let jobs_dir = args
            .jobs_dir
            .unwrap_or_else(|| PathBuf::from(daimyo_exec::JOBS_DIR));
        let id = args
            .job_id
            .unwrap_or_else(|| fail(format!("--id is required\n{USAGE}")));
        write_reply(&daimyo_exec::jobs::stop_job(&jobs_dir, &id));
    }
}
