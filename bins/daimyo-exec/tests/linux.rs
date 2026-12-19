//! `daimyo-exec` on a real Linux kernel: path confinement, the file
//! primitives, the script runner and Landlock. Tests needing Landlock skip
//! (and say so) on a kernel without it.
#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::{Command, Stdio};

use daimyo_exec::proto::{GrepMatch, Reply, Request};
use daimyo_exec::{EXIT_SETUP, EXIT_TIMED_OUT, TIMEOUT_MARKER, confine, serve};

const BIN: &str = env!("CARGO_BIN_EXE_daimyo-exec");

fn tree() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    fs::create_dir_all(work.join("src/nested")).unwrap();
    fs::write(work.join("src/lib.rs"), "fn alpha() {}\nfn beta() {}\n").unwrap();
    fs::write(work.join("src/nested/mod.rs"), "// alpha again\n").unwrap();
    fs::write(work.join("README"), "alpha\n").unwrap();
    fs::write(work.join("blob.bin"), b"alpha\0binary").unwrap();
    fs::create_dir_all(dir.path().join("outside")).unwrap();
    fs::write(dir.path().join("outside/secret"), "secret alpha\n").unwrap();
    (dir, work)
}

#[test]
fn confine_refuses_dot_dot_absolute_and_symlink_escapes() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    symlink(work.join("src"), work.join("inner")).unwrap();
    assert!(confine(&work, "../outside/secret").is_err());
    assert!(confine(&work, "/etc/passwd").is_err());
    assert!(confine(&work, "a//b").is_err());
    assert!(confine(&work, "escape/secret").is_err());
    assert!(confine(&work, "escape/new/file").is_err());
    let inner = confine(&work, "inner/lib.rs").unwrap();
    assert!(inner.ends_with("work/src/lib.rs"), "{}", inner.display());
    let fresh = confine(&work, "new/dir/file.txt").unwrap();
    assert!(fresh.ends_with("work/new/dir/file.txt"));
    assert!(confine(&work, "").unwrap().ends_with("work"));
}

#[test]
fn read_reports_missing_too_large_and_escapes() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside/secret"), work.join("leak")).unwrap();
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "README".into(),
                max_bytes: 100
            }
        ),
        Reply::Content {
            content: b"alpha\n".to_vec()
        }
    );
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "README".into(),
                max_bytes: 2
            }
        ),
        Reply::TooLarge { size: 6 }
    );
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "nope".into(),
                max_bytes: 2
            }
        ),
        Reply::NotFound
    );
    assert_eq!(
        serve(
            &work,
            Request::Read {
                path: "src".into(),
                max_bytes: 2
            }
        ),
        Reply::NotFound
    );
    assert!(matches!(
        serve(&work, Request::Read { path: "leak".into(), max_bytes: 100 }),
        Reply::Failed { message } if message.contains("outside the work root")
    ));
}

#[test]
fn write_creates_parents_and_compares_before_writing() {
    let (dir, work) = tree();
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "a/b/c.txt".into(),
                content: b"one".to_vec(),
                expect: None
            }
        ),
        Reply::Written
    );
    assert_eq!(fs::read(work.join("a/b/c.txt")).unwrap(), b"one");
    // A stale expectation changes nothing.
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "a/b/c.txt".into(),
                content: b"two".to_vec(),
                expect: Some(b"zero".to_vec()),
            }
        ),
        Reply::Conflict
    );
    assert_eq!(fs::read(work.join("a/b/c.txt")).unwrap(), b"one");
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "a/b/c.txt".into(),
                content: b"two!".to_vec(),
                expect: Some(b"one".to_vec()),
            }
        ),
        Reply::Written
    );
    assert_eq!(fs::read(work.join("a/b/c.txt")).unwrap(), b"two!");
    // Expecting content of a missing file is a conflict, not a create.
    assert_eq!(
        serve(
            &work,
            Request::Write {
                path: "missing".into(),
                content: b"x".to_vec(),
                expect: Some(Vec::new()),
            }
        ),
        Reply::Conflict
    );
    assert!(!work.join("missing").exists());
    // No write through a link out of the root.
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    assert!(matches!(
        serve(
            &work,
            Request::Write {
                path: "escape/x".into(),
                content: b"x".to_vec(),
                expect: None
            }
        ),
        Reply::Failed { .. }
    ));
    assert!(!dir.path().join("outside/x").exists());
}

#[test]
fn glob_lists_matching_regular_files_without_following_links() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    let Reply::Paths { paths, truncated } = serve(
        &work,
        Request::Glob {
            pattern: "**/*.rs".into(),
        },
    ) else {
        panic!("not paths");
    };
    assert!(!truncated);
    assert_eq!(paths, vec!["src/lib.rs", "src/nested/mod.rs"]);
    let Reply::Paths { paths, .. } = serve(
        &work,
        Request::Glob {
            pattern: "src/nested/*".into(),
        },
    ) else {
        panic!("not paths");
    };
    assert_eq!(paths, vec!["src/nested/mod.rs"]);
}

#[test]
fn grep_matches_text_files_in_path_order_and_caps() {
    let (dir, work) = tree();
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    let Reply::Matches { matches } = serve(
        &work,
        Request::Grep {
            pattern: "alpha".into(),
            path: String::new(),
            max_matches: 10,
        },
    ) else {
        panic!("not matches");
    };
    let found: Vec<(&str, u64)> = matches.iter().map(|m| (m.path.as_str(), m.line)).collect();
    assert_eq!(
        found,
        vec![("README", 1), ("src/lib.rs", 1), ("src/nested/mod.rs", 1)]
    );
    let Reply::Matches { matches } = serve(
        &work,
        Request::Grep {
            pattern: "^fn".into(),
            path: "src/lib.rs".into(),
            max_matches: 1,
        },
    ) else {
        panic!("not matches");
    };
    assert_eq!(
        matches,
        vec![GrepMatch {
            path: "src/lib.rs".into(),
            line: 1,
            text: "fn alpha() {}".into()
        }]
    );
    assert!(matches!(
        serve(
            &work,
            Request::Grep {
                pattern: "(".into(),
                path: String::new(),
                max_matches: 1
            }
        ),
        Reply::Failed { .. }
    ));
    assert!(matches!(
        serve(
            &work,
            Request::Grep {
                pattern: "x".into(),
                path: "nope".into(),
                max_matches: 1
            }
        ),
        Reply::Failed { .. }
    ));
}

#[test]
fn empty_dir_removes_read_only_trees_but_keeps_the_dir() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let locked = dir.path().join("a/b");
    fs::create_dir_all(&locked).unwrap();
    fs::write(locked.join("f"), "x").unwrap();
    fs::write(dir.path().join(".hidden"), "x").unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o500)).unwrap();
    fs::set_permissions(dir.path().join("a"), fs::Permissions::from_mode(0o500)).unwrap();
    daimyo_exec::empty_dir(dir.path()).unwrap();
    assert!(dir.path().is_dir());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

fn landlock() -> bool {
    let abi = daimyo_exec::landlock_abi();
    if abi.is_none() {
        eprintln!("SKIP: this kernel enforces no Landlock");
    }
    abi.is_some()
}

fn shell(work: &Path, extra: &[&str], script: &str) -> std::process::Output {
    let mut cmd = Command::new(BIN);
    cmd.arg("shell").arg("--work").arg(work);
    for arg in extra {
        cmd.arg(arg);
    }
    cmd.arg("--")
        .arg(script)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

#[test]
fn shell_confines_writes_to_the_work_root_and_rw_dirs() {
    if !landlock() {
        return;
    }
    let (dir, work) = tree();
    let scratch = dir.path().join("scratch");
    fs::create_dir_all(&scratch).unwrap();
    let outside = dir.path().join("outside");
    let script = format!(
        "set -u; echo in > made.txt && echo ok-in; \
         echo s > {scratch}/s && echo ok-scratch; \
         cat {outside}/secret >/dev/null && echo ok-read; \
         echo x > {outside}/written 2>/dev/null && echo LEAK || echo denied-out; \
         rm -f {outside}/secret 2>/dev/null && echo LEAK || echo denied-rm",
        scratch = scratch.display(),
        outside = outside.display(),
    );
    let out = shell(
        &work,
        &["--rw", scratch.to_str().unwrap(), "--rw", "/dev"],
        &script,
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    for want in ["ok-in", "ok-scratch", "ok-read", "denied-out", "denied-rm"] {
        assert!(stdout.contains(want), "missing {want}: {stdout}");
    }
    assert!(!stdout.contains("LEAK"), "{stdout}");
    assert!(work.join("made.txt").exists());
    assert!(!outside.join("written").exists());
    assert!(outside.join("secret").exists());
}

#[test]
fn shell_read_only_refuses_work_root_writes() {
    if !landlock() {
        return;
    }
    let (_dir, work) = tree();
    let out = shell(
        &work,
        &["--read-only", "--rw", "/dev"],
        "cat README && (echo x > new.txt 2>/dev/null && echo LEAK || echo denied)",
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("alpha") && stdout.contains("denied"),
        "{stdout}"
    );
    assert!(!work.join("new.txt").exists());
}

#[test]
fn shell_runs_in_cwd_and_refuses_escaping_cwd() {
    if !landlock() {
        return;
    }
    let (dir, work) = tree();
    let out = shell(
        &work,
        &["--cwd", "src/nested", "--rw", "/dev"],
        "pwd; exit 3",
    );
    assert_eq!(out.status.code(), Some(3));
    assert!(
        String::from_utf8_lossy(&out.stdout)
            .trim_end()
            .ends_with("work/src/nested")
    );
    symlink(dir.path().join("outside"), work.join("escape")).unwrap();
    let out = shell(&work, &["--cwd", "escape"], "pwd");
    assert_eq!(out.status.code(), Some(EXIT_SETUP));
}

#[test]
fn shell_times_out_and_kills_background_jobs() {
    if !landlock() {
        return;
    }
    let (_dir, work) = tree();
    let out = shell(
        &work,
        &["--timeout-ms", "300", "--rw", "/dev"],
        "sleep 30 & echo $! > bg.pid; sleep 30",
    );
    assert_eq!(out.status.code(), Some(EXIT_TIMED_OUT));
    assert!(String::from_utf8_lossy(&out.stderr).contains(TIMEOUT_MARKER));
    let pid: i32 = fs::read_to_string(work.join("bg.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let alive = fs::read_to_string(format!("/proc/{pid}/stat"))
        .map(|stat| {
            !stat
                .rsplit_once(')')
                .unwrap()
                .1
                .trim_start()
                .starts_with('Z')
        })
        .unwrap_or(false);
    assert!(!alive, "background job {pid} survived the timeout");
    // A script that ends also takes its background jobs with it.
    let out = shell(
        &work,
        &["--rw", "/dev"],
        "sleep 30 & echo $! > bg2.pid; echo done",
    );
    assert_eq!(out.status.code(), Some(0));
    let pid: i32 = fs::read_to_string(work.join("bg2.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let alive = fs::read_to_string(format!("/proc/{pid}/stat"))
        .map(|stat| {
            !stat
                .rsplit_once(')')
                .unwrap()
                .1
                .trim_start()
                .starts_with('Z')
        })
        .unwrap_or(false);
    assert!(!alive, "background job {pid} outlived its script");
}

#[test]
fn op_serves_json_requests_under_confinement() {
    if !landlock() {
        return;
    }
    let (_dir, work) = tree();
    let run = |extra: &[&str], req: &Request| {
        use std::io::Write;
        let mut child = Command::new(BIN)
            .arg("op")
            .arg("--work")
            .arg(&work)
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(req).unwrap())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        serde_json::from_slice::<Reply>(&out.stdout).unwrap()
    };
    let write = Request::Write {
        path: "n/x".into(),
        content: b"x".to_vec(),
        expect: None,
    };
    assert_eq!(run(&[], &write), Reply::Written);
    assert!(matches!(
        run(&["--read-only"], &write),
        Reply::Failed { .. }
    ));
    assert_eq!(
        run(
            &["--read-only"],
            &Request::Read {
                path: "n/x".into(),
                max_bytes: 9
            }
        ),
        Reply::Content {
            content: b"x".to_vec()
        }
    );
}
