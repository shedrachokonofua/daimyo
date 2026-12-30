#!/usr/bin/env python3
"""Fast SQLx preflight and conservative Rust MR selection. Run from the repo root."""
import argparse
import json
import os
from pathlib import Path
import re
import select as io_select
import subprocess
import sys
import time

MIGRATIONS = Path("crates/daimyo-store/migrations")
ENGINE = "daimyo-engine"
MOLECULE = "daimyo-molecule"
MOLECULE_AGENT_TARGET = "wasm32-wasip2"
# The log reader shows the last 262,144 bytes of a job. This bounds the repeated
# output, and leaves room for the line per binary and the runner's timestamps.
RECAP_LIMIT = 100 * 1024
ANSI = re.compile(r"\x1b\[[0-9;]*m")
# Cargo's line before each test binary, or before a crate's doc tests.
HEADING = re.compile(r"\s+(?:Running (?P<target>.+?\.rs) \((?:.*[/\\])?(?P<binary>[^/\\]+-[0-9a-f]{16})\)"
                     r"|(?P<doc>Doc-tests \S+))")
TEST_FILE = re.compile(r"(?:crates|bins)/[^/]+/(tests/[^/]+\.rs)")


def check_migrations(directory=MIGRATIONS):
    # SQLx stores the numeric version, so 0157 and 157 collide. A reversible
    # migration is one matching up/down pair, never two different up files.
    versions = {}
    errors = []
    for path in sorted(directory.iterdir()):
        if not path.name.endswith(".sql"):
            continue
        match = re.fullmatch(r"([0-9]+)_(.+)\.sql", path.name)
        if not match or not path.is_file() or path.is_symlink() or int(match[1]) >= 2**63:
            errors.append(f"Invalid SQLx migration: {path.name}")
            continue
        versions.setdefault(int(match[1]), []).append(path.name)
    for version, files in versions.items():
        if len(files) == 1 and not files[0].endswith((".up.sql", ".down.sql")):
            continue
        if (len(files) == 2 and files[0].endswith(".down.sql")
                and files[1] == files[0][:-9] + ".up.sql"):
            continue
        errors.append(f"SQLx version {version} is ambiguous or unpaired: {', '.join(files)}")
    if not versions:
        errors.append(f"No SQL migrations found in {directory}")
    if errors:
        raise ValueError("\n".join(errors))
    return len(versions)


def affected(metadata, paths):
    """All local consumers, including build, dev, optional and target-specific edges."""
    root = Path(metadata["workspace_root"])
    members = set(metadata["workspace_members"])
    packages = [p for p in metadata["packages"] if p["id"] in members]
    by_path = {Path(p["manifest_path"]).parent: p["name"] for p in packages}
    if len(by_path) != len(members) or not members:
        raise ValueError("incomplete Cargo metadata")
    reverse = {name: set() for name in by_path.values()}
    if len(reverse) != len(members):
        raise ValueError("ambiguous package names")
    for package in packages:
        for dep in package["dependencies"]:
            if dep.get("path") and Path(dep["path"]) in by_path:
                reverse[by_path[Path(dep["path"])]].add(package["name"])
    selected = set()
    for name in paths:
        p = Path(name)
        # Only shrink on unambiguous package-local Rust changes. Manifests,
        # build scripts, external fixtures, migrations and CI inputs run everything.
        if (len(p.parts) < 4 or p.parts[0] not in {"bins", "crates"}
                or p.parts[2] not in {"src", "tests", "benches", "examples"}
                or p.suffix != ".rs" or ".." in p.parts):
            return None
        owner = by_path.get(root.joinpath(*p.parts[:2]))
        if not owner:
            return None
        selected.add(owner)
    pending = list(selected)
    while pending:
        new = reverse[pending.pop()] - selected
        pending.extend(new)
        selected.update(new)
    return sorted(selected) if selected else None


def run(*args):
    return subprocess.check_output(args, encoding="utf-8", stderr=subprocess.PIPE)


class NoBase(Exception):
    """This pipeline has no merge request diff to read."""


def changed_paths(env):
    """Paths that differ between the merge request diff base and the checkout."""
    base = env.get("CI_MERGE_REQUEST_DIFF_BASE_SHA", "")
    if not re.fullmatch(r"[a-f0-9]{40}", base) or base == "0" * 40:
        raise NoBase("missing MR base")
    if env.get("CI_COMMIT_SHA") != run("git", "rev-parse", "HEAD").strip():
        raise NoBase("checkout does not match MR")
    run("git", "merge-base", "--is-ancestor", base, "HEAD")
    paths = run("git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD").split("\0")
    return [p for p in paths if p]


def select(env):
    if not (env.get("CI_PIPELINE_SOURCE") == "merge_request_event"
            and env.get("CI_COMMIT_REF_PROTECTED") == "false"
            and env.get("CI_MERGE_REQUEST_EVENT_TYPE") == "detached"
            and env.get("DAIMYO_FULL_TESTS", "0") == "0"):
        return None, "full validation required"
    try:
        paths = changed_paths(env)
        meta = json.loads(run("cargo", "metadata", "--no-deps", "--format-version=1", "--locked", "--offline"))
        picked = affected(meta, paths)
    except NoBase as exc:
        return None, str(exc)
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError, TypeError) as exc:
        return None, f"cannot establish complete selection ({type(exc).__name__})"
    return (picked, "reverse dependency closure") if picked else (None, "shared or unknown inputs")


def command(lane, packages):
    args = ["cargo", "test", "--locked", "--no-fail-fast"]
    if lane == "engine":
        return args + ["-p", ENGINE] if packages is None or ENGINE in packages else []
    if packages is None:
        return args + ["--workspace"] + (["--exclude", ENGINE] if lane == "workspace" else [])
    chosen = [name for name in packages if lane == "combined" or name != ENGINE]
    # The sandbox tests run the daimyo-exec program. Cargo builds it only when
    # its own package is selected, not for the sandbox's library dependency.
    if "daimyo-sandbox" in chosen and "daimyo-exec" not in chosen:
        chosen.append("daimyo-exec")
    return args + [arg for name in chosen for arg in ("-p", name)] if chosen else []


def needs_molecule_agent(lane, packages):
    return lane in {"workspace", "combined"} and (packages is None or MOLECULE in packages)


def build_molecule_agent(env, cwd=None):
    installed = run("rustup", "target", "list", "--installed").splitlines()
    if MOLECULE_AGENT_TARGET not in installed:
        subprocess.run(["rustup", "target", "add", MOLECULE_AGENT_TARGET], check=True)
    # Unset CI's workspace target dir and Linux mold linker flag so the guest
    # wasm32-wasip2 build uses Molecule's own target dir and default wasm linker.
    guest_env = {k: v for k, v in env.items() if k not in {"CARGO_TARGET_DIR", "RUSTFLAGS"}}
    subprocess.run(
        ["bash", ".daimyo-sources/molecule/agents/molecule-agent/build.sh"],
        env=guest_env,
        cwd=cwd,
        check=True,
    )
    root = Path(cwd) if cwd is not None else Path.cwd()
    env["MOLECULE_COMPONENTS"] = str(root / ".daimyo-sources/molecule/target/components")
    env["MOLECULE_REQUIRE_COMPONENTS"] = "1"


class TestBinary:
    def __init__(self, label, repeat):
        self.label = label
        self.result = None
        self.output = bytearray() if repeat else None  # emptied once it cannot fit
        self.size = 0


class Recap:
    """Follows cargo test output and renders what the end of the job log repeats."""

    def __init__(self, env):
        self.binaries = []
        self.changed, self.unavailable = [], None
        try:
            self.changed = [p for p in changed_paths(env) if TEST_FILE.fullmatch(p)]
        except NoBase as exc:
            self.unavailable = str(exc)
        except Exception as exc:  # The recap must never stop the test run.
            self.unavailable = type(exc).__name__
        # Cargo names a target relative to its package, so two packages with the
        # same file name both match.
        self.targets = {TEST_FILE.fullmatch(p)[1] for p in self.changed}

    def feed(self, line):
        """Take one line of output, with its newline and any color codes."""
        text = ANSI.sub("", line.decode("utf-8", "replace")).rstrip("\r\n")
        heading = HEADING.fullmatch(text)
        if heading:
            target = heading["target"]
            label = f"{target} ({heading['binary']})" if target else heading["doc"]
            self.binaries.append(TestBinary(label, target in self.targets))
        if not self.binaries:
            return
        binary = self.binaries[-1]
        if text.startswith("test result:"):
            binary.result = line.rstrip(b"\r\n")
        if binary.output is not None:
            binary.size += len(line)
            if binary.size <= RECAP_LIMIT:
                binary.output += line
            else:
                binary.output.clear()

    def render(self):
        out = bytearray(b"\n== Rust test recap ==\n")

        def say(text):
            out.extend(text.encode("utf-8", "replace") + b"\n")

        if self.unavailable:
            say(f"No valid merge request base ({self.unavailable}). Changed test output is not repeated.")
        else:
            say(f"-- Output of changed test files: {', '.join(self.changed) or 'none changed'}")
            used, left_out = 0, []
            for binary in self.binaries:
                if binary.output is None:
                    continue
                header = f"--- {binary.label} ---\n".encode()
                size = len(header) + binary.size + 1  # a final newline may be added
                if used + size > RECAP_LIMIT:
                    left_out.append(binary)
                    continue
                used += size
                out += header + binary.output
                if not out.endswith(b"\n"):
                    out += b"\n"
            for binary in left_out:
                say(f"Left out, over the {RECAP_LIMIT} byte limit: {binary.label}, {binary.size} bytes")
        say("-- All test binaries")
        if not self.binaries:
            say("No test binary ran.")
        for binary in self.binaries:
            out += f"{binary.label}: ".encode() + (binary.result or b"no test result line") + b"\n"
        return bytes(out)


def stream(args, feed):
    """Run args, copying both of its output streams to the job log as they arrive.

    Returns the exit status as a shell reports it.
    """
    log = sys.stdout.buffer
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as child:
        pipe = child.stdout.fileno()
        pending, drain_until = b"", None
        while True:
            # A process that a test leaves behind can hold the pipe open. Once
            # the child has exited, read what is there and stop.
            if drain_until is None and child.poll() is not None:
                drain_until = time.monotonic() + 5
            exited = drain_until is not None
            if exited and time.monotonic() > drain_until:
                break
            if not io_select.select([pipe], [], [], 0 if exited else 0.1)[0]:
                if exited:
                    break
                continue
            chunk = os.read(pipe, 65536)
            if not chunk:
                break
            log.write(chunk)
            log.flush()
            *lines, pending = (pending + chunk).split(b"\n")
            for line in lines:
                feed(line + b"\n")
        if pending:
            feed(pending)
    return child.returncode if child.returncode >= 0 else 128 - child.returncode


def run_tests(args, env):
    """Run cargo, then end the log with the recap. Only cargo decides the status."""
    recap = Recap(env)
    problems = []

    def feed(line):
        if not problems:
            try:
                recap.feed(line)
            except Exception as exc:
                problems.append(exc)

    status = stream(args, feed)
    try:
        try:
            if problems:
                raise problems[0]
            text = recap.render()
        except Exception as exc:
            text = f"\n== Rust test recap ==\nRecap failed ({type(exc).__name__}: {exc}).\n".encode()
        sys.stdout.buffer.write(text)
        sys.stdout.buffer.flush()
    except OSError as exc:
        print(f"Cannot write the Rust test recap: {exc}", file=sys.stderr)
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check", "plan", "workspace", "engine"])
    action = parser.parse_args().action
    if action == "check":
        try:
            count = check_migrations()
        except (ValueError, OSError) as exc:
            raise SystemExit(str(exc))
        print(f"Verified {count} unique migration versions")
        return
    packages, reason = select(os.environ)
    plan = {"packages": packages, "reason": reason}
    print(json.dumps(plan, sort_keys=True), flush=True)
    if action == "plan":
        return
    # Avoid verbose panic backtraces obscuring concise test failure diagnostics in CI logs.
    os.environ.setdefault("RUST_BACKTRACE", "0")
    # A bins-only MR has no separate engine job. Include any affected engine
    # consumers here and also cover them in the full fallback.
    combined = action == "workspace" and os.environ.get("DAIMYO_BIN_TESTS") == "1"
    lane = "combined" if combined else action
    args = command(lane, packages)
    if not args:
        print(f"No affected packages in the {action} group")
        return
    if needs_molecule_agent(lane, packages):
        build_molecule_agent(os.environ)
    sys.exit(run_tests(args, os.environ))


if __name__ == "__main__":
    main()
