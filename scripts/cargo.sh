#!/usr/bin/env bash
# Cargo for the Coder workspace: target directories on the node's local disk,
# one per checkout/worktree, builds run one at a time, and the target dirs
# together kept under a disk budget.
#
#   scripts/cargo.sh test -p daimyo-engine
#
# /home/coder is a Ceph RBD volume: several builds writing their own target/
# there at once saturate it (load 70+, dozens of processes blocked on I/O).
# /tmp is the node's local overlay disk; it is wiped on workspace restart, so
# the first build after a restart is cold.
#
# Worktrees must NOT share one target dir: cargo identifies workspace path
# crates by their workspace-relative path and fingerprints by mtime, so the
# same crate in two worktrees reuses the other's artifacts and compiles
# against the wrong source. Each worktree gets /tmp/daimyo-target/<dir name>.
#
# The overlay disk is the node's, shared with every pod on it: on 2026-10-10
# eight worktrees' targets reached 131 GB and the kubelet evicted the
# workspace. Before each build (under the lock) this deletes the targets of
# worktrees that no longer exist, then the least recently used other targets
# until the total fits DAIMYO_TARGET_BUDGET_GB (default 60).
# Run it inside the dev shell (`nix develop ~/.daimyo-shell ...`).
set -euo pipefail
root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
targets=/tmp/daimyo-target
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$targets/$(basename "$root")}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
budget_kb=$(( ${DAIMYO_TARGET_BUDGET_GB:-60} * 1024 * 1024 ))
mkdir -p "$CARGO_TARGET_DIR"

# Hold the build lock for pruning and for the whole cargo run (fd 9 stays
# open across exec).
exec 9>/tmp/daimyo-cargo.lock
flock 9

src_parent="$(dirname "$root")"
for dir in "$targets"/*/; do
  dir="${dir%/}"
  [ "$dir" = "$CARGO_TARGET_DIR" ] && continue
  [ -d "$src_parent/$(basename "$dir")" ] || rm -rf "$dir"
done

total_kb() { du -sk "$targets" 2>/dev/null | cut -f1; }
while [ "$(total_kb)" -gt "$budget_kb" ]; do
  # Oldest-used first; the current worktree's target is never a candidate.
  oldest="$(find "$targets" -mindepth 1 -maxdepth 1 -type d ! -path "$CARGO_TARGET_DIR" \
    -printf '%T@ %p\n' | sort -n | head -n1 | cut -d' ' -f2-)"
  [ -n "$oldest" ] || break
  echo "cargo.sh: over the ${DAIMYO_TARGET_BUDGET_GB:-60} GB target budget; removing $oldest" >&2
  rm -rf "$oldest"
done
touch "$CARGO_TARGET_DIR"

exec cargo "$@"
