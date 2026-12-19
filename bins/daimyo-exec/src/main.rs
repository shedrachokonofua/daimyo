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

    use daimyo_exec::proto::{Reply, Request, TargetReply, TargetRequest};
    use daimyo_exec::{EXIT_SETUP, EXIT_SIGNALED, EXIT_TIMED_OUT, Outcome, Policy};

    const USAGE: &str = "usage:
  daimyo-exec install <dest>
  daimyo-exec init
  daimyo-exec probe
  daimyo-exec shell --work <dir> [--rw <dir>]... [--read-only] [--home <dir>]
                    [--cwd <rel>] [--nix-develop] [--timeout-ms <n>] -- <script>
  daimyo-exec op --work <dir> [--rw <dir>]... [--read-only]   (JSON request on stdin)
  daimyo-exec target --work <dir> [--rw <dir>]... [--read-only]   (JSON target request on stdin)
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
        let mode = args.next().and_then(|m| m.into_string().ok());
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
            Ok(req) => match args.policy.apply() {
                Err(e) => failed(e),
                Ok(_) => daimyo_exec::target::serve(&args.policy.work, req),
            },
        };
        let mut stdout = std::io::stdout().lock();
        let _ = serde_json::to_writer(&mut stdout, &reply);
        let _ = stdout.write_all(b"\n");
    }
}
