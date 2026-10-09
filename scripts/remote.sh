#!/usr/bin/env bash
# Run a command in the Coder dev workspace against this working tree.
# Edits happen locally; this mirrors the tree (without build outputs or .git)
# to the workspace and runs the command inside the nix dev shell there.
#
#   scripts/remote.sh cargo test -p daimyo-engine
#   DAIMYO_REMOTE=other-host scripts/remote.sh cargo build
set -euo pipefail

HOST="${DAIMYO_REMOTE:-daimyo-dev}"
DIR="${DAIMYO_REMOTE_DIR:-daimyo}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

rsync -a --delete \
  --exclude /target --exclude /.git --exclude node_modules --exclude .venv \
  --exclude __pycache__ --exclude .pytest_cache \
  "$ROOT/" "$HOST:$DIR/"

# The dev shell is evaluated from a directory holding only flake.nix and
# flake.lock. Evaluating the checkout itself (no .git after rsync) would copy
# the whole tree, target/ included, into /nix/store on every change.
SHELL_DIR=.daimyo-shell
# Disk guard: below 20 GiB free, drop target/ of mirrors untouched for 6 h
# (finished agents' trees) before building. Never touches the active mirror.
ssh "$HOST" "avail=\$(df --output=avail -k ~ | tail -1); if [ \"\$avail\" -lt 20971520 ]; then for d in ~/daimyo*/; do [ \"\$d\" = ~/$DIR/ ] && continue; [ -d \"\$d/target\" ] && [ -z \"\$(find \"\$d\" -maxdepth 1 -mmin -360 -print -quit)\" ] && rm -rf \"\$d/target\"; done; fi" || true
ssh "$HOST" "mkdir -p ~/$SHELL_DIR"
rsync -a --checksum "$ROOT/flake.nix" "$ROOT/flake.lock" "$HOST:$SHELL_DIR/"

printf -v cmd '%q ' "$@"
inner="cd ~/$DIR && nix develop ~/$SHELL_DIR --profile ~/.local/state/daimyo-devshell -c sh -c $(printf %q "$cmd") 2>&1 | { grep -v '^warning: Git tree' || true; }; exit \${PIPESTATUS[0]}"
exec ssh "$HOST" "bash -c $(printf %q "$inner")"
