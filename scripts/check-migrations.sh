#!/usr/bin/env bash
# Reject duplicate numeric SQLx migration prefixes in the working tree and, on
# merge request pipelines, against both the MR target branch and default branch
# so stale branches cannot silently collide with migrations already on main.
# For a non-default target branch, ignore a target file only when it exists in
# CI_MERGE_REQUEST_DIFF_BASE_SHA and no longer exists in the working tree.
# Files added to the target branch after the base commit remain in the check.
# The default branch is always compared in full. If
# CI_MERGE_REQUEST_DIFF_BASE_SHA is set and cannot be read, fail with exit 1.
set -euo pipefail

migrations_dir="${1:-crates/daimyo-store/migrations}"

python3 - "$migrations_dir" <<'PY'
import os
import pathlib
import re
import subprocess
import sys

migrations_dir = pathlib.Path(sys.argv[1])


def parse_entries(names, check_files=None):
    versions = {}
    errors = []
    for name in sorted(names):
        if not name.endswith(".sql"):
            continue
        match = re.fullmatch(r"([0-9]+)_(.+)\.sql", name)
        if not match or int(match[1]) >= 2**63:
            errors.append(f"Invalid SQLx migration filename: {name}")
            continue
        if check_files is not None:
            path = check_files / name
            if not path.is_file() or path.is_symlink():
                errors.append(f"Invalid SQLx migration file (not a regular file): {name}")
                continue
        versions.setdefault(int(match[1]), []).append(name)
    for version, files in versions.items():
        if len(files) == 1 and not files[0].endswith((".up.sql", ".down.sql")):
            continue
        if (
            len(files) == 2
            and files[0].endswith(".down.sql")
            and files[1] == files[0][:-9] + ".up.sql"
        ):
            continue
        errors.append(
            f"Duplicate or invalid migration version {version}: {', '.join(files)}"
        )
    return versions, errors


if not migrations_dir.is_dir():
    sys.exit(f"error: migrations directory does not exist: {migrations_dir}")

local_names = [p.name for p in migrations_dir.iterdir()]
local_versions, errors = parse_entries(local_names, check_files=migrations_dir)
if not local_versions:
    errors.append(f"No SQL migrations found in {migrations_dir}")

def load_base_names(base_sha, dir_posix):
    present = subprocess.run(
        ["git", "cat-file", "-e", f"{base_sha}^{{commit}}"],
        capture_output=True,
        text=True,
    )
    ref = base_sha
    if present.returncode != 0:
        fetch = subprocess.run(
            ["git", "fetch", "--no-tags", "--depth=1", "origin", base_sha],
            capture_output=True,
            text=True,
        )
        if fetch.returncode != 0:
            return None, (
                f"Failed to fetch CI_MERGE_REQUEST_DIFF_BASE_SHA ({base_sha}) "
                f"for migration collision check: {fetch.stderr.strip()}"
            )
        ref = "FETCH_HEAD"
    listing = subprocess.run(
        ["git", "ls-tree", "--name-only", ref, "--", dir_posix + "/"],
        capture_output=True,
        text=True,
    )
    if listing.returncode != 0:
        return None, (
            f"Failed to list {dir_posix}/ at CI_MERGE_REQUEST_DIFF_BASE_SHA "
            f"({base_sha}): {listing.stderr.strip()}"
        )
    return {
        pathlib.PurePosixPath(line).name
        for line in listing.stdout.splitlines()
        if line.strip()
    }, None


if os.environ.get("CI_PIPELINE_SOURCE") == "merge_request_event":
    default_branch = os.environ.get("CI_DEFAULT_BRANCH", "").strip()
    branches = []
    for key in ("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", "CI_DEFAULT_BRANCH"):
        branch = os.environ.get(key, "").strip()
        if branch and branch not in branches:
            branches.append(branch)
    dir_posix = migrations_dir.as_posix()
    local_name_set = set(local_names)
    base_sha = os.environ.get("CI_MERGE_REQUEST_DIFF_BASE_SHA", "").strip()
    base_names = None
    base_failed = False
    if base_sha:
        base_names, base_err = load_base_names(base_sha, dir_posix)
        if base_err is not None:
            errors.append(base_err)
            base_failed = True
    for branch in branches:
        if branch != default_branch and base_failed:
            continue
        fetch = subprocess.run(
            ["git", "fetch", "--no-tags", "--depth=1", "origin", branch],
            capture_output=True,
            text=True,
        )
        if fetch.returncode != 0:
            errors.append(
                f"Failed to fetch origin/{branch} for migration collision check: "
                f"{fetch.stderr.strip()}"
            )
            continue
        listing = subprocess.run(
            ["git", "ls-tree", "--name-only", "FETCH_HEAD", "--", dir_posix + "/"],
            capture_output=True,
            text=True,
        )
        if listing.returncode != 0:
            errors.append(
                f"Failed to list {dir_posix}/ on origin/{branch}: {listing.stderr.strip()}"
            )
            continue
        remote_names = [
            pathlib.PurePosixPath(line).name
            for line in listing.stdout.splitlines()
            if line.strip()
        ]
        if branch != default_branch and base_names is not None:
            remote_names = [
                name
                for name in remote_names
                if not (name in base_names and name not in local_name_set)
            ]
        remote_versions, remote_errors = parse_entries(remote_names)
        for err in remote_errors:
            errors.append(f"origin/{branch}: {err}")
        for version, local_files in sorted(local_versions.items()):
            remote_files = remote_versions.get(version)
            if remote_files is not None and local_files != remote_files:
                errors.append(
                    f"Migration version {version} collides with origin/{branch}: "
                    f"local={', '.join(local_files)} vs origin/{branch}={', '.join(remote_files)}"
                )

if errors:
    sys.exit("\n".join(errors))

print(f"OK: {len(local_versions)} unique migration versions in {migrations_dir}")
PY
