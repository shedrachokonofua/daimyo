#!/usr/bin/env bash
# Materialize the pinned Molecule source for Cargo and wasm component builds.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
manifest="$root/Cargo.toml"

parse_molecule() {
  local mode="$1"
  if ! command -v python3 >/dev/null 2>&1; then
    echo "error: python3 (3.11+ with stdlib tomllib) is required to parse $manifest" >&2
    exit 1
  fi
  python3 - "$manifest" "$mode" <<'PY'
import json
import pathlib
import re
import sys

if sys.version_info < (3, 11):
    sys.exit(
        "error: Python 3.11+ (stdlib tomllib) is required to parse Cargo.toml "
        f"(found {sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro})"
    )
import tomllib

manifest = pathlib.Path(sys.argv[1])
mode = sys.argv[2]
if not manifest.is_file():
    sys.exit(f"error: missing manifest {manifest}")

data = tomllib.loads(manifest.read_text(encoding="utf-8"))
deps = data.get("workspace", {}).get("dependencies")
if not isinstance(deps, dict):
    sys.exit(f"error: missing [workspace.dependencies] in {manifest}")

crates = ("molecule-host", "molecule-cli", "molecule-mcp")
gits = {}
revs = {}
for name in crates:
    spec = deps.get(name)
    if not isinstance(spec, dict):
        sys.exit(f"error: {name} must be a table dependency in [workspace.dependencies] of {manifest}")
    forbidden = sorted(k for k in ("path", "branch", "tag") if k in spec)
    if forbidden:
        sys.exit(
            f"error: {name} in {manifest} must pin git+rev only "
            f"(unexpected keys: {', '.join(forbidden)})"
        )
    git_url = spec.get("git")
    rev = spec.get("rev")
    if (
        not isinstance(git_url, str)
        or not git_url
        or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in git_url)
    ):
        sys.exit(f"error: {name} in {manifest} is missing a valid git URL")
    if not isinstance(rev, str) or not re.fullmatch(r"[0-9a-f]{40}", rev):
        sys.exit(
            f"error: {name} in {manifest} must pin a 40-char lowercase hex rev (got {rev!r})"
        )
    gits[name] = git_url
    revs[name] = rev

if len(set(gits.values())) != 1:
    sys.exit(f"error: molecule dependencies in {manifest} disagree on git URL: {gits}")
if len(set(revs.values())) != 1:
    sys.exit(f"error: molecule dependencies in {manifest} disagree on rev: {revs}")

git_url = next(iter(gits.values()))
rev = next(iter(revs.values()))
if mode == "revision":
    print(rev)
elif mode == "manifest":
    print("[workspace.dependencies]")
    for name in crates:
        print(f"{name} = {{ git = {json.dumps(git_url)}, rev = {json.dumps(rev)} }}")
else:
    sys.exit(f"error: unknown mode {mode!r}")
PY
}

case "${1:-}" in
  --print-revision)
    [ "$#" -eq 1 ] || { echo "usage: $0 [--print-revision|--print-manifest|DESTINATION]" >&2; exit 2; }
    parse_molecule revision
    exit 0
    ;;
  --print-manifest)
    [ "$#" -eq 1 ] || { echo "usage: $0 [--print-revision|--print-manifest|DESTINATION]" >&2; exit 2; }
    parse_molecule manifest
    exit 0
    ;;
  --*)
    echo "usage: $0 [--print-revision|--print-manifest|DESTINATION]" >&2
    exit 2
    ;;
esac

revision="$(parse_molecule revision)"
destination="${1:-$root/.daimyo-sources/molecule}"
if [ -L "$destination" ] || { [ -e "$destination" ] && [ ! -d "$destination" ]; }; then
  echo "Refusing non-directory or symlink Molecule source at $destination." >&2
  exit 1
fi
mkdir -p "$(dirname -- "$destination")"
lock="${destination}.prepare-lock"
if ! mkdir -- "$lock"; then
  echo "Molecule source preparation is already locked at $lock; refusing to change it." >&2
  exit 1
fi
# Build the expected tree in a disposable index. Never stage changes in
# the dependency checkout or reset local work to make a comparison pass.
lock="$(cd "$lock" && pwd)"
trap 'rm -rf -- "$lock"' EXIT
source_dir="$destination"
if [ ! -d "$destination" ]; then
  source_dir="$lock/source"
  repo_url="${MOLECULE_GIT_URL:-https://github.com/shedrachokonofua/molecule.git}"
  git clone --no-checkout "$repo_url" "$source_dir"
  git -C "$source_dir" checkout --detach "$revision"
elif [ "$(git -C "$destination" rev-parse HEAD 2>/dev/null || true)" != "$revision" ]; then
  echo "Molecule source at $destination differs from pinned revision $revision; move it aside and rerun $0." >&2
  exit 1
fi

export LC_ALL=C
shopt -s nullglob
patches=("$root"/harness/molecule/patches/*.patch)
expected_git() {
  GIT_INDEX_FILE="$lock/index" git -C "$source_dir" "$@"
}
expected_git read-tree "$revision"
for patch in "${patches[@]}"; do
  expected_git apply --cached "$patch"
done
expected=$(expected_git write-tree)

# Accept either the exact patched checkout or a pristine pinned checkout.
# Comparing the index separately also catches staged edits hidden by a revert.
if ! git -C "$source_dir" diff --cached --quiet "$revision" -- ||
   [ -n "$(expected_git ls-files --others --exclude-standard)" ]; then
  echo "Molecule source at $destination has local changes; move it aside and rerun $0." >&2
  exit 1
fi
if ! expected_git diff --quiet --no-ext-diff --; then
  if ! git -C "$source_dir" diff --quiet --no-ext-diff -- ||
     [ -n "$(git -C "$source_dir" ls-files --others --exclude-standard)" ]; then
    echo "Molecule source at $destination has local changes; move it aside and rerun $0." >&2
    exit 1
  fi
  git -C "$source_dir" diff --binary "$revision" "$expected" | git -C "$source_dir" apply
fi
if [ "$source_dir" != "$destination" ]; then
  mv -- "$source_dir" "$destination"
fi
