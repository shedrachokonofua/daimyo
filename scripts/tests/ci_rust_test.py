"""Regression tests for the checks that decide how much CI work to run."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / "ci_rust.py"
sys.path.insert(0, str(SCRIPT.parent))
import ci_rust as ci  # noqa: E402


class Migrations(unittest.TestCase):
    def test_cargo_tracks_the_whole_embedded_directory(self):
        # This declaration is what allows CI to keep the dependency target
        # across added and removed migrations.
        root = Path(__file__).resolve().parents[2]
        build = root / ci.MIGRATIONS.parent / "build.rs"
        self.assertIn('println!("cargo:rerun-if-changed=migrations");', build.read_text())

    def check(self, *files):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for name in files:
                (directory / name).touch()
            return ci.check_migrations(directory)

    def test_versions(self):
        self.assertEqual(self.check("1_create.sql", "notes.md", "020_pair.up.sql",
                                    "020_pair.down.sql", "999_x.sql"), 3)

    def test_report_every_collision(self):
        with self.assertRaises(ValueError) as error:
            self.check("0157_a.sql", "157_b.sql", "158_a.sql", "158_b.sql")
        self.assertIn("version 157", str(error.exception))
        self.assertIn("version 158", str(error.exception))

    def test_malformed(self):
        for files in [[], ["malformed.sql"], ["-1_a.sql"], ["9223372036854775808_b.sql"],
                      ["1_a.down.sql"], ["1_a.up.sql"], ["2_a.up.sql", "2_b.down.sql"],
                      ["3_a.sql", "3_a.up.sql", "3_a.down.sql"]]:
            with self.subTest(files=files), self.assertRaises(ValueError):
                self.check(*files)
        with tempfile.TemporaryDirectory() as temp:
            (Path(temp) / "1_link.sql").symlink_to(__file__)
            with self.assertRaises(ValueError):
                ci.check_migrations(Path(temp))


def package(name, path, *dependencies):
    return {"id": "id-" + name, "name": name,
            "manifest_path": "/work/" + path + "/Cargo.toml",
            "dependencies": list(dependencies)}


PACKAGES = [
    package("lib", "crates/lib", {"kind": "dev", "path": "/work/crates/bridge"}),
    package("bridge", "crates/bridge", {"optional": True, "path": "/work/crates/lib"}),
    package(ci.ENGINE, "crates/engine", {"kind": "build", "path": "/work/crates/bridge"}),
    package("app", "bins/server", {"target": "cfg(unix)", "path": "/work/crates/engine"}),
    package("tool", "bins/tool", {"name": "serde"}),
]
META = {"workspace_root": "/work", "workspace_members": [p["id"] for p in PACKAGES],
        "packages": PACKAGES}
MR = {"CI_PIPELINE_SOURCE": "merge_request_event", "CI_COMMIT_REF_PROTECTED": "false",
      "CI_MERGE_REQUEST_EVENT_TYPE": "detached", "CI_MERGE_REQUEST_DIFF_BASE_SHA": "a" * 40,
      "CI_COMMIT_SHA": "b" * 40}


class Selection(unittest.TestCase):
    def test_reverse_edges_and_cycles(self):
        self.assertEqual(ci.affected(META, ["crates/bridge/src/lib.rs"]),
                         ["app", "bridge", ci.ENGINE, "lib"])
        self.assertEqual(ci.affected(META, ["bins/server/tests/end to end.rs"]), ["app"])
        self.assertEqual(ci.affected(META, ["bins/tool/examples/new.rs", "crates/engine/src/x.rs"]),
                         ["app", ci.ENGINE, "tool"])

    def test_shared_or_ambiguous(self):
        for path in ["Cargo.lock", ".sqlx/query.json", "crates/lib/build.rs", "bins/tool/Cargo.toml",
                     "crates/store/migrations/1.sql", "crates/unknown/src/lib.rs", "docs/x.rs",
                     "bins/tool/src/../lib.rs", "crates/engine/tests/data.json"]:
            with self.subTest(path=path):
                self.assertIsNone(ci.affected(META, ["bins/server/src/main.rs", path]))
        self.assertIsNone(ci.affected(META, []))
        with self.assertRaises(ValueError):
            ci.affected(dict(META, packages=PACKAGES[:-1]), ["bins/server/src/main.rs"])

    def test_unprotected_detached_mrs_only(self):
        for key, value in [("CI_PIPELINE_SOURCE", "push"), ("CI_COMMIT_REF_PROTECTED", "true"),
                           ("CI_MERGE_REQUEST_EVENT_TYPE", "merged_result"),
                           ("CI_MERGE_REQUEST_DIFF_BASE_SHA", "0" * 40), ("DAIMYO_FULL_TESTS", "1")]:
            with self.subTest(key=key), patch.object(ci, "run") as run:
                self.assertIsNone(ci.select({**MR, key: value})[0])
                run.assert_not_called()
        for key in MR:
            self.assertIsNone(ci.select({k: v for k, v in MR.items() if k != key})[0])

    def test_verify_base_and_checkout(self):
        head = MR["CI_COMMIT_SHA"]
        with patch.object(ci, "run", side_effect=["c" * 40]):
            self.assertIsNone(ci.select(MR)[0])
        with patch.object(ci, "run", side_effect=[head, subprocess.CalledProcessError(1, "git")]):
            self.assertIsNone(ci.select(MR)[0])
        with patch.object(ci, "run", side_effect=[head, "", "bins/tool/src/main.rs\0",
                                                   json.dumps(META)]) as run:
            self.assertEqual(ci.select(MR)[0], ["tool"])
            run.assert_any_call("git", "merge-base", "--is-ancestor", "a" * 40, "HEAD")
            run.assert_any_call("git", "diff", "--no-renames", "--name-only", "-z", "a" * 40, "HEAD")

    def test_lanes_never_drop_or_duplicate_engine(self):
        cargo = ["cargo", "test", "--locked", "--no-fail-fast"]
        self.assertEqual(ci.command("workspace", None), cargo + ["--workspace", "--exclude", ci.ENGINE])
        self.assertEqual(ci.command("engine", None), cargo + ["-p", ci.ENGINE])
        self.assertEqual(ci.command("combined", None), cargo + ["--workspace"])
        self.assertEqual(ci.command("engine", ["app"]), [])
        self.assertEqual(ci.command("workspace", [ci.ENGINE]), [])
        both = ["app", ci.ENGINE]
        self.assertEqual(ci.command("workspace", both), cargo + ["-p", "app"])
        self.assertEqual(ci.command("engine", both), cargo + ["-p", ci.ENGINE])
        self.assertEqual(ci.command("combined", both), cargo + ["-p", "app", "-p", ci.ENGINE])

    def test_sandbox_selection_builds_the_exec_helper(self):
        cargo = ["cargo", "test", "--locked", "--no-fail-fast"]
        sandbox, helper = "daimyo-sandbox", "daimyo-exec"
        both = cargo + ["-p", sandbox, "-p", helper]
        for lane in ["workspace", "combined"]:
            with self.subTest(lane=lane):
                self.assertEqual(ci.command(lane, [sandbox]), both)
                self.assertEqual(ci.command(lane, ["app"]), cargo + ["-p", "app"])
                args = ci.command(lane, [helper, sandbox])
                self.assertEqual(args, cargo + ["-p", helper, "-p", sandbox])
        self.assertEqual(ci.command("engine", [sandbox]), [])
        self.assertEqual(ci.command("engine", [sandbox, ci.ENGINE]), cargo + ["-p", ci.ENGINE])
    def test_molecule_agent_build_selection_and_env(self):
        self.assertTrue(ci.needs_molecule_agent("workspace", None))
        self.assertTrue(ci.needs_molecule_agent("combined", None))
        self.assertTrue(ci.needs_molecule_agent("workspace", [ci.MOLECULE]))
        self.assertTrue(ci.needs_molecule_agent("combined", [ci.MOLECULE, ci.ENGINE]))
        self.assertFalse(ci.needs_molecule_agent("engine", None))
        self.assertFalse(ci.needs_molecule_agent("engine", [ci.MOLECULE]))
        self.assertFalse(ci.needs_molecule_agent("workspace", ["app"]))

        env = {"PATH": "/usr/bin", "CARGO_TARGET_DIR": "/tmp/target", "RUSTFLAGS": "-Clink-arg=-fuse-ld=mold"}
        with patch.object(ci, "run", return_value="x86_64-unknown-linux-gnu\n") as run, \
             patch.object(ci.subprocess, "run") as sub_run:
            ci.build_molecule_agent(env, cwd="/repo")
            run.assert_called_once_with("rustup", "target", "list", "--installed")
            self.assertEqual(sub_run.call_count, 2)
            self.assertEqual(sub_run.call_args_list[0].args, (["rustup", "target", "add", "wasm32-wasip2"],))
            build_call = sub_run.call_args_list[1]
            self.assertEqual(build_call.args, (["bash", ".daimyo-sources/molecule/agents/molecule-agent/build.sh"],))
            self.assertNotIn("CARGO_TARGET_DIR", build_call.kwargs["env"])
            self.assertNotIn("RUSTFLAGS", build_call.kwargs["env"])
            self.assertEqual(build_call.kwargs["cwd"], "/repo")
            self.assertEqual(env["MOLECULE_COMPONENTS"], "/repo/.daimyo-sources/molecule/target/components")
            self.assertEqual(env["MOLECULE_REQUIRE_COMPONENTS"], "1")

        env_ready = {"PATH": "/usr/bin"}
        with patch.object(ci, "run", return_value="wasm32-wasip2\n"), \
             patch.object(ci.subprocess, "run") as sub_run:
            ci.build_molecule_agent(env_ready, cwd="/repo")
            self.assertEqual(sub_run.call_count, 1)


# Stands in for cargo as a real child process. `test` runs the Python in
# FAKE_TEST, which writes to both streams the way cargo and its binaries do.
FAKE_CARGO = """#!{python}
import os, sys
if sys.argv[1] != "test":
    sys.exit(1)

def status(text):  # cargo's colored status lines, on stderr
    os.write(2, ("\\x1b[1m\\x1b[92m     " + text.replace(" ", "\\x1b[0m ", 1) + "\\n").encode())

def running(target, name):
    status(f"Running {{target}} (/ci/target/debug/deps/{{name}}-0123456789abcdef)")

def out(text):
    os.write(1, (text + "\\n").encode())

exec(os.environ["FAKE_TEST"])
"""

TWO_PACKAGES = """
running("unittests src/lib.rs", "one")
out("test result: ok. 1 passed")
running("tests/changed.rs", "changed")
os.write(2, b"changed: from stderr\\n")
out("memory: 123 bytes")
out("test result: \\x1b[32mok\\x1b[0m. 2 passed")
running("tests/same.rs", "same")
out("output of the unchanged binary")
out("test result: ok. 3 passed")
running("tests/changed.rs", "changed")
out("second package")
out("test result: FAILED. 0 passed; 1 failed")
running("tests/crash.rs", "crash")
out("about to crash")
status("Doc-tests one")
out("test result: ok. 4 passed")
sys.exit(101)
"""


class Recap(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "repo"
        bin_dir = Path(temp.name) / "bin"
        bin_dir.mkdir()
        cargo = bin_dir / "cargo"
        cargo.write_text(FAKE_CARGO.format(python=sys.executable))
        cargo.chmod(0o755)
        # The workspace lane builds the Molecule guest before it runs cargo.
        rustup = bin_dir / "rustup"
        rustup.write_text(f"#!/bin/sh\necho {ci.MOLECULE_AGENT_TARGET}\n")
        rustup.chmod(0o755)
        # A clean environment: the CI_* variables of this job must not leak in.
        self.env = {"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}", "HOME": temp.name}
        self.root.mkdir()
        self.git("init", "-q")
        for name in ["crates/a/tests/changed.rs", "crates/a/tests/same.rs", "bins/b/tests/changed.rs"]:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("old\n")
        guest = self.root / ".daimyo-sources/molecule/agents/molecule-agent/build.sh"
        guest.parent.mkdir(parents=True)
        guest.write_text("echo guest built\n")
        base = self.commit()
        (self.root / "crates/a/tests/changed.rs").write_text("new\n")
        (self.root / "bins/b/tests/changed.rs").write_text("new\n")
        self.merge_request = {"CI_MERGE_REQUEST_DIFF_BASE_SHA": base, "CI_COMMIT_SHA": self.commit()}

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
            cwd=self.root, env=self.env, encoding="utf-8")

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-qm", "c")
        return self.git("rev-parse", "HEAD").strip()

    def ci(self, fake_test, env=None):
        env = {**self.env, **(self.merge_request if env is None else env), "FAKE_TEST": fake_test}
        done = subprocess.run([sys.executable, "-B", str(SCRIPT), "workspace"], cwd=self.root,
                              env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
        self.assertEqual(done.stderr, b"")
        log, marker, recap = done.stdout.decode().partition("\n== Rust test recap ==\n")
        self.assertTrue(marker, done.stdout)
        return done.returncode, log, recap

    def test_repeats_changed_files_and_lists_every_binary(self):
        status, log, recap = self.ci(TWO_PACKAGES)
        self.assertEqual(status, 101)
        self.assertLess(log.index("guest built"), log.index("tests/changed.rs"))
        # Both streams reach the log unchanged, in the order they were written.
        self.assertIn("\x1b[0m tests/changed.rs", log)
        self.assertLess(log.index("changed: from stderr"), log.index("memory: 123 bytes"))
        self.assertLess(log.index("memory: 123 bytes"), log.index("tests/same.rs"))
        repeated, _, listed = recap.partition("-- All test binaries\n")
        for line in ["changed: from stderr", "memory: 123 bytes", "second package"]:
            self.assertIn(line, repeated)
        self.assertNotIn("output of the unchanged binary", repeated)
        self.assertNotIn("about to crash", repeated)
        self.assertEqual(listed.splitlines(), [
            "unittests src/lib.rs (one-0123456789abcdef): test result: ok. 1 passed",
            "tests/changed.rs (changed-0123456789abcdef): test result: \x1b[32mok\x1b[0m. 2 passed",
            "tests/same.rs (same-0123456789abcdef): test result: ok. 3 passed",
            "tests/changed.rs (changed-0123456789abcdef): test result: FAILED. 0 passed; 1 failed",
            "tests/crash.rs (crash-0123456789abcdef): no test result line",
            "Doc-tests one: test result: ok. 4 passed",
        ])

    def test_exit_status(self):
        self.assertEqual(self.ci("out('done')")[0], 0)
        status, _, recap = self.ci("running('tests/changed.rs', 'c'); os.kill(os.getpid(), 9)")
        self.assertEqual(status, 137)
        self.assertIn("tests/changed.rs (c-0123456789abcdef): no test result line", recap)

    def test_without_a_base_only_lists_binaries(self):
        for env, reason in [({}, "missing MR base"),
                            ({**self.merge_request, "CI_COMMIT_SHA": "c" * 40},
                             "checkout does not match MR"),
                            ({**self.merge_request, "CI_MERGE_REQUEST_DIFF_BASE_SHA": "d" * 40},
                             "CalledProcessError")]:
            with self.subTest(reason=reason):
                status, _, recap = self.ci(TWO_PACKAGES, env)
                self.assertEqual(status, 101)
                self.assertIn(f"No valid merge request base ({reason})", recap)
                self.assertNotIn("memory: 123 bytes", recap)
                self.assertIn("tests/crash.rs (crash-0123456789abcdef): no test result line", recap)

    def test_size_limit_names_what_was_left_out(self):
        status, _, recap = self.ci("""
running("tests/changed.rs", "big")
for _ in range(3000):
    out("x" * 99)
out("test result: ok. 1 passed")
running("tests/changed.rs", "small")
out("small output")
""")
        self.assertEqual(status, 0)
        repeated, _, listed = recap.partition("-- All test binaries\n")
        self.assertIn("Left out, over the 102400 byte limit: tests/changed.rs (big-0123456789abcdef)",
                      repeated)
        self.assertIn("small output", repeated)
        self.assertNotIn("xxx", recap)
        self.assertIn("(big-0123456789abcdef): test result: ok. 1 passed", listed)
        self.assertLess(len(recap), ci.RECAP_LIMIT)

    def test_leftover_process_does_not_hold_the_job(self):
        started = time.monotonic()
        status, log, _ = self.ci(
            "import subprocess; subprocess.Popen(['sleep', '40']); out('last line'); sys.exit(3)")
        self.assertEqual(status, 3)
        self.assertIn("last line", log)
        self.assertLess(time.monotonic() - started, 30)

    def test_recap_problem_keeps_the_status(self):
        for method in ["feed", "render"]:
            for code in [0, 7]:
                log = io.TextIOWrapper(io.BytesIO())
                with self.subTest(method=method, code=code), patch.object(sys, "stdout", log), \
                        patch.object(ci.Recap, method, side_effect=KeyError("broken")):
                    child = [sys.executable, "-c", f"print('ran'); raise SystemExit({code})"]
                    self.assertEqual(ci.run_tests(child, {}), code)
                    self.assertIn(b"ran\n\n== Rust test recap ==\nRecap failed (KeyError",
                                  log.buffer.getvalue())


if __name__ == "__main__":
    unittest.main()
