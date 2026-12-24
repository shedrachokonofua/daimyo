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

# 2. Ensure Bun matches so/moira's lockfileVersion 2 runtime (1.5.0).
MOIRA_BUN_VERSION="${MOIRA_BUN_VERSION:-1.5.0}"
BUN_BIN="$(command -v bun || true)"
CURRENT_BUN_VERSION=""
if [ -n "$BUN_BIN" ]; then
  CURRENT_BUN_VERSION="$("$BUN_BIN" --version 2>/dev/null || true)"
fi
if [ "$CURRENT_BUN_VERSION" != "$MOIRA_BUN_VERSION" ]; then
  echo "Installing Bun v$MOIRA_BUN_VERSION (found ${CURRENT_BUN_VERSION:-none})"
  if command -v unzip >/dev/null 2>&1; then
    curl -fsSL https://bun.sh/install | BUN_INSTALL="$WORK_DIR/bun" bash -s -- "bun-v$MOIRA_BUN_VERSION"
    BUN_BIN="$WORK_DIR/bun/bin/bun"
  else
    case "$(uname -m)" in
      x86_64) bun_arch="x64" ;;
      aarch64|arm64) bun_arch="aarch64" ;;
      *) echo "unsupported arch for Bun download: $(uname -m)" >&2; exit 1 ;;
    esac
    py_bin="$(command -v python3 || command -v /opt/awscli/bin/python || true)"
    if [ -z "$py_bin" ]; then
      echo "neither unzip nor python3 is available to extract Bun v$MOIRA_BUN_VERSION" >&2
      exit 1
    fi
    mkdir -p "$WORK_DIR/bun/bin"
    curl -fsSL "https://github.com/oven-sh/bun/releases/download/bun-v${MOIRA_BUN_VERSION}/bun-linux-${bun_arch}.zip" -o "$WORK_DIR/bun.zip"
    "$py_bin" -m zipfile -e "$WORK_DIR/bun.zip" "$WORK_DIR/bun-extract"
    mv "$WORK_DIR/bun-extract/bun-linux-${bun_arch}/bun" "$WORK_DIR/bun/bin/bun"
    chmod +x "$WORK_DIR/bun/bin/bun"
    BUN_BIN="$WORK_DIR/bun/bin/bun"
  fi
fi
echo "Using bun $("$BUN_BIN" --version) at $BUN_BIN"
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
