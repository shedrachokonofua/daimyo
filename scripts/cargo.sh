#!/usr/bin/env bash
# Cargo for the Coder workspace: target directories on the node's local disk,
# one per checkout/worktree, and builds run one at a time.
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
# Run it inside the dev shell (`nix develop ~/.daimyo-shell ...`).
set -euo pipefail
root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/daimyo-target/$(basename "$root")}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
mkdir -p "$CARGO_TARGET_DIR"
exec flock /tmp/daimyo-cargo.lock cargo "$@"
