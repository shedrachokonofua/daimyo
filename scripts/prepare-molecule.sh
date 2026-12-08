#!/usr/bin/env bash
# Materialize the pinned Molecule source for Cargo and wasm component builds.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
revision=4eed94aefd81ee42d86f48515b4f44a9a673f423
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
trap 'rmdir -- "$lock"' EXIT
if [ -d "$destination" ]; then
  if [ "$(git -C "$destination" rev-parse HEAD 2>/dev/null || true)" != "$revision" ]; then
    echo "Molecule source at $destination differs from pinned revision $revision; move it aside and rerun $0." >&2
    exit 1
  fi
  if ! git -C "$destination" diff --quiet --no-ext-diff ||
     [ -n "$(git -C "$destination" ls-files --others --exclude-standard)" ]; then
    echo "Molecule source at $destination has local changes; move it aside and rerun $0." >&2
    exit 1
  fi
  exit 0
fi
staging="$(mktemp -d "${destination}.XXXXXX")"
trap 'rm -rf -- "$staging"; rmdir -- "$lock"' EXIT
repo_url="${MOLECULE_GIT_URL:-https://github.com/shedrachokonofua/molecule.git}"
git clone --no-checkout "$repo_url" "$staging"
git -C "$staging" checkout --detach "$revision"
mv -- "$staging" "$destination"
rmdir -- "$lock"
trap - EXIT
