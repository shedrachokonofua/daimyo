#!/usr/bin/env bash
# Cargo for the Coder workspace: target directories on the node's local disk,
# one per checkout/worktree, a few builds at a time, and the target dirs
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
# workspace. Before each build (under the slot lock) this deletes the targets
# of worktrees that no longer exist, then the least recently used other
# targets until the total fits DAIMYO_TARGET_BUDGET_GB (default 60). A target
# dir whose worktree holds another slot lock is in use and is never removed.
# The current target dir is created only after the slot lock and the pruning:
# a build waiting for a slot may have had its directory pruned by the one
# before it.
#
# Run it inside the dev shell (`nix develop ~/.daimyo-shell ...`).
set -euo pipefail
root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
targets=/tmp/daimyo-target
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$targets/$(basename "$root")}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}"
budget_kb=$(( ${DAIMYO_TARGET_BUDGET_GB:-60} * 1024 * 1024 ))
mkdir -p "$targets"

# One of DAIMYO_CARGO_SLOTS (default 2) build slots. Each slot's lock file
# records the worktree holding it, which is what keeps eviction off a target
# dir another build is using. fd 9 stays open across the exec below.
slots="${DAIMYO_CARGO_SLOTS:-2}"
[ "$slots" -ge 1 ] || slots=1
slot=-1
for ((try = 0; ; try++)); do
  for ((i = 0; i < slots; i++)); do
    exec 9<>"/tmp/daimyo-cargo.lock.$i"
    if flock -n 9; then
      : > "/tmp/daimyo-cargo.lock.$i"
      printf '%s\n' "$root" >&9
      slot=$i
      break
    fi
    exec 9>&-
  done
  [ "$slot" -ge 0 ] && break
  [ "$try" -eq 0 ] && echo "cargo.sh: all $slots build slots busy; waiting" >&2
  sleep 2
done

src_parent="$(dirname "$root")"
# Target dirs another live build holds a slot for. Matching is by the
# recorded worktree path, so a stale record whose lock was just released is
# not protected.
in_use=" "
for ((i = 0; i < slots; i++)); do
  [ "$i" -eq "$slot" ] && continue
  lock="/tmp/daimyo-cargo.lock.$i"
  holder="$(cat "$lock" 2>/dev/null || true)"
  exec 8<>"$lock"
  if flock -n 8; then
    exec 8>&-
  else
    exec 8>&-
    [ -n "$holder" ] && in_use="$in_use$targets/$(basename "$holder") "
  fi
done

for dir in "$targets"/*; do
  [ -e "$dir" ] || continue
  [ "$dir" = "$CARGO_TARGET_DIR" ] && continue
  [[ "$in_use" == *" $dir "* ]] && continue
  # Stray non-directories (an older cargo.sh could leave a zero-byte file
  # where a pruned target dir was) and targets of removed worktrees go.
  if [ ! -d "$dir" ] || [ ! -d "$src_parent/$(basename "$dir")" ]; then
    rm -rf "$dir"
  fi
done

total_kb() { du -sk "$targets" 2>/dev/null | cut -f1; }
while [ "$(total_kb)" -gt "$budget_kb" ]; do
  # Oldest-used first; the current worktree's target and any target another
  # slot is building into are never candidates.
  oldest="$(find "$targets" -mindepth 1 -maxdepth 1 -type d ! -path "$CARGO_TARGET_DIR" \
    -printf '%T@ %p\n' | sort -n | while read -r mtime path; do
      [[ "$in_use" == *" $path "* ]] && continue
      printf '%s\n' "$path"
      break
    done)"
  [ -n "$oldest" ] || break
  echo "cargo.sh: over the ${DAIMYO_TARGET_BUDGET_GB:-60} GB target budget; removing $oldest" >&2
  rm -rf "$oldest"
done

# Create (or repair) this build's target dir now that nothing else can prune
# it, and mark it most recently used.
[ -e "$CARGO_TARGET_DIR" ] && [ ! -d "$CARGO_TARGET_DIR" ] && rm -f "$CARGO_TARGET_DIR"
mkdir -p "$CARGO_TARGET_DIR"
touch -c "$CARGO_TARGET_DIR"

bash "$root/scripts/prepare-molecule.sh"
exec cargo "$@"
