#!/usr/bin/env bash
# Materialize the same pinned and patched Molecule source for Cargo and wasm.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
revision=b5e6dbdffd8e3ad850df92551638c510693d2d41
patch="$root/harness/molecule/patches/$revision/session-background-jobs.patch"
destination="${1:-$root/.daimyo-sources/molecule}"
if command -v sha256sum >/dev/null 2>&1; then
  digest="$(sha256sum "$patch")"
else
  digest="$(shasum -a 256 "$patch")"
fi
digest="${digest%% *}"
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
  if [ "$(cat "$destination/.daimyo-patch-sha256" 2>/dev/null || true)" != "$digest" ] ||
     [ "$(git -C "$destination" rev-parse HEAD)" != "$revision" ]; then
    echo "Molecule source at $destination differs from the pinned patch; move it aside and rerun $0." >&2
    exit 1
  fi
  # Compare all tracked content to the exact patched tree without changing
  # the checkout index or discarding any developer edits.
  index="$(mktemp)"
  rm -f -- "$index"
  trap 'rm -f -- "$index"; rmdir -- "$lock"' EXIT
  export GIT_INDEX_FILE="$index"
  git -C "$destination" read-tree "$revision"
  git -C "$destination" apply --cached "$patch"
  if ! git -C "$destination" diff --quiet --no-ext-diff ||
     [ -n "$(git -C "$destination" ls-files --others --exclude-standard --exclude=.daimyo-patch-sha256)" ]; then
    echo "Molecule source at $destination has local changes; move it aside and rerun $0." >&2
    exit 1
  fi
  exit 0
fi
staging="$(mktemp -d "${destination}.XXXXXX")"
trap 'rm -rf -- "$staging"; rmdir -- "$lock"' EXIT
git clone --no-checkout https://gitlab.home.shdr.ch/so/molecule.git "$staging"
git -C "$staging" checkout --detach "$revision"
git -C "$staging" apply --check "$patch"
git -C "$staging" apply "$patch"
printf '%s\n' "$digest" > "$staging/.daimyo-patch-sha256"
mv -- "$staging" "$destination"
rmdir -- "$lock"
trap - EXIT
