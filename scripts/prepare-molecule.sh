#!/usr/bin/env bash
# Materialize the pinned Molecule source for Cargo and wasm component builds.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
revision=ad814afe131f9e47b4d7021b2da3bb894a836d5e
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
