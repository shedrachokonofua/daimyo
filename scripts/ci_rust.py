#!/usr/bin/env python3
"""Fast SQLx preflight and conservative Rust MR selection. Run from the repo root."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess

MIGRATIONS = Path("crates/daimyo-store/migrations")
ENGINE = "daimyo-engine"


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


def select(env):
    if not (env.get("CI_PIPELINE_SOURCE") == "merge_request_event"
            and env.get("CI_COMMIT_REF_PROTECTED") == "false"
            and env.get("CI_MERGE_REQUEST_EVENT_TYPE") == "detached"
            and env.get("DAIMYO_FULL_TESTS", "0") == "0"):
        return None, "full validation required"
    base = env.get("CI_MERGE_REQUEST_DIFF_BASE_SHA", "")
    if not re.fullmatch(r"[a-f0-9]{40}", base) or base == "0" * 40:
        return None, "missing MR base"
    try:
        if env.get("CI_COMMIT_SHA") != run("git", "rev-parse", "HEAD").strip():
            return None, "checkout does not match MR"
        run("git", "merge-base", "--is-ancestor", base, "HEAD")
        paths = run("git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD").split("\0")
        meta = json.loads(run("cargo", "metadata", "--no-deps", "--format-version=1", "--locked", "--offline"))
        picked = affected(meta, [p for p in paths if p])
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
    return args + [arg for name in chosen for arg in ("-p", name)] if chosen else []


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
    # A bins-only MR has no separate engine job. Include any affected engine
    # consumers here and also cover them in the full fallback.
    combined = action == "workspace" and os.environ.get("DAIMYO_BIN_TESTS") == "1"
    args = command("combined" if combined else action, packages)
    if not args:
        print(f"No affected packages in the {action} group")
        return
    os.execvp(args[0], args)


if __name__ == "__main__":
    main()
