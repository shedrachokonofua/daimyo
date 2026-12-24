#!/usr/bin/env bash
# Run real Daimyo (Broker::mint, TaskTokenIssuer, LocalSigner, daimyo-sidecar)
# against real Moira at the merged group commit with real Postgres 17.
# Fails hard (never skips) if Moira cannot be fetched, migrated, or started.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
MOIRA_COMMIT="${MOIRA_PINNED_SHA:-50b30476be4cf1bcd432ff07621be7f097acf882}"
MOIRA_URL="${MOIRA_GIT_URL:-${CI_SERVER_URL:?CI_SERVER_URL or MOIRA_GIT_URL is required}/so/moira.git}"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/daimyo-moira-int.XXXXXX")"
trap 'rm -rf -- "$WORK_DIR"' EXIT

: "${DAIMYO_TEST_DATABASE_URL:?DAIMYO_TEST_DATABASE_URL is required}"

# 1. Fetch Moira at the pinned merged group commit (fail hard on auth/clone error).
MOIRA_DIR="$WORK_DIR/moira"
echo "Cloning so/moira at $MOIRA_COMMIT from $MOIRA_URL"
git clone --no-checkout "$MOIRA_URL" "$MOIRA_DIR"
git -C "$MOIRA_DIR" fetch --depth=1 origin "$MOIRA_COMMIT" 2>/dev/null || git -C "$MOIRA_DIR" fetch origin
git -C "$MOIRA_DIR" checkout --detach "$MOIRA_COMMIT"

# 2. Check Bun runtime and install Moira's locked production dependencies.
BUN_BIN="$(command -v bun || true)"
if [ -z "$BUN_BIN" ]; then
  echo "bun is required to run so/moira" >&2
  exit 1
fi
echo "Using bun $($BUN_BIN --version) at $BUN_BIN"
(cd "$MOIRA_DIR" && "$BUN_BIN" install --frozen-lockfile --production)
printf '[install]\nauto = "disable"\n' > "$MOIRA_DIR/bunfig.toml"

# 3. Create a clean database for Moira and run real migrations.
MOIRA_DB_NAME="moira_integration_$$"
psql "$DAIMYO_TEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS \"$MOIRA_DB_NAME\";"
psql "$DAIMYO_TEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"$MOIRA_DB_NAME\";"
trap 'psql "$DAIMYO_TEST_DATABASE_URL" -v ON_ERROR_STOP=0 -c "DROP DATABASE IF EXISTS \"$MOIRA_DB_NAME\" WITH (FORCE);" >/dev/null 2>&1 || true; rm -rf -- "$WORK_DIR"' EXIT

MOIRA_DATABASE_URL="${DAIMYO_TEST_DATABASE_URL%/*}/$MOIRA_DB_NAME"
export MOIRA_DATABASE_URL
export MOIRA_APP_DIR="$MOIRA_DIR"
export MOIRA_BUN="$BUN_BIN"

(cd "$MOIRA_DIR" && "$BUN_BIN" --no-install run src/main.ts migrate)

# 4. Build the real daimyo-sidecar binary and run the integration test suite.
cargo build --locked -p daimyo-sidecar
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
export DAIMYO_SIDECAR_BIN="$TARGET_DIR/debug/daimyo-sidecar"
if [ ! -x "$DAIMYO_SIDECAR_BIN" ]; then
  echo "missing compiled daimyo-sidecar binary at $DAIMYO_SIDECAR_BIN" >&2
  exit 1
fi

cargo test --locked -p daimyo-broker --test moira_integration -- --ignored --nocapture --test-threads=1
