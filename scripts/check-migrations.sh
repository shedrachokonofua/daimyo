#!/usr/bin/env bash
# Reject duplicate numeric SQLx migration prefixes in the working tree and, on
# merge request pipelines, against both the MR target branch and default branch
# so stale branches cannot silently collide with migrations already on main.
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

if os.environ.get("CI_PIPELINE_SOURCE") == "merge_request_event":
    branches = []
    for key in ("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", "CI_DEFAULT_BRANCH"):
        branch = os.environ.get(key, "").strip()
        if branch and branch not in branches:
            branches.append(branch)
    dir_posix = migrations_dir.as_posix()
    for branch in branches:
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
