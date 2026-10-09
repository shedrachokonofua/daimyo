#!/usr/bin/env bash
# Cargo for the Coder workspace: every checkout and worktree shares one target
# directory on the node's local disk, and builds run one at a time.
#
#   scripts/cargo.sh test -p daimyo-engine
#
# /home/coder is a Ceph RBD volume: several builds writing their own target/
# there at once saturate it (load 70+, dozens of processes blocked on I/O).
# /tmp is the node's local overlay disk; it is wiped on workspace restart, so
# the first build after a restart is cold. Cargo fingerprints by source path,
# so worktrees still rebuild their own workspace crates but share every
# dependency. Run it inside the dev shell (`nix develop ~/.daimyo-shell ...`).
set -euo pipefail
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/daimyo-target}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
mkdir -p "$CARGO_TARGET_DIR"
exec flock /tmp/daimyo-cargo.lock cargo "$@"
