#!/usr/bin/env bash
# Dev stack without Docker (Coder workspaces): PostgreSQL 17, NATS JetStream and a
# SeaweedFS S3 gateway as user processes from nixpkgs, on the same ports and
# credentials as deploy/dev/compose.yaml.
#
#   scripts/dev-native.sh up | down | status | env
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${DAIMYO_DEV_STATE:-$HOME/.local/share/daimyo-dev}"
PKGS=(nixpkgs#postgresql_17 nixpkgs#nats-server nixpkgs#seaweedfs)

in_nix() { nix shell "${PKGS[@]}" -c "$@"; }

wait_for() { # name, command...
  local name="$1"; shift
  for _ in $(seq 1 60); do "$@" >/dev/null 2>&1 && return 0; sleep 0.5; done
  echo "$name did not become ready; see $STATE/logs" >&2
  return 1
}

up() {
  mkdir -p "$STATE"/{pg,nats,s3,logs}

  if [ ! -f "$STATE/pg/PG_VERSION" ]; then
    printf 'daimyo\n' >"$STATE/pwfile"
    in_nix initdb -D "$STATE/pg" -U daimyo --pwfile="$STATE/pwfile" -A scram-sha-256 >"$STATE/logs/initdb.log"
    rm -f "$STATE/pwfile"
  fi
  if ! in_nix pg_ctl -D "$STATE/pg" status >/dev/null 2>&1; then
    # Dynamic shared memory lives in the data directory (mmap), not /dev/shm:
    # a workspace's /dev/shm is small (64 MiB on Coder), and parallel test
    # databases fill it until every query fails with 53100 "could not resize
    # shared memory segment". Parallel query workers are off for the same
    # reason; dev data is tiny.
    in_nix pg_ctl -D "$STATE/pg" -l "$STATE/logs/postgres.log" \
      -o "-c listen_addresses=127.0.0.1 -p 5432 -k $STATE -c max_connections=400 -c dynamic_shared_memory_type=mmap -c max_parallel_workers_per_gather=0" start >/dev/null
  fi
  wait_for postgres in_nix pg_isready -h 127.0.0.1 -p 5432
  PGPASSWORD=daimyo in_nix psql -h 127.0.0.1 -U daimyo -d postgres -tAc \
    "SELECT 1 FROM pg_database WHERE datname='daimyo'" | grep -q 1 ||
    PGPASSWORD=daimyo in_nix psql -h 127.0.0.1 -U daimyo -d postgres -qc "CREATE DATABASE daimyo"
  PGPASSWORD=daimyo in_nix psql -h 127.0.0.1 -U daimyo -d daimyo -q -f "$ROOT/deploy/dev/initdb.sql"

  if [ ! -f "$STATE/nats.pid" ] || ! kill -0 "$(cat "$STATE/nats.pid")" 2>/dev/null; then
    nohup nix shell nixpkgs#nats-server -c nats-server -js -sd "$STATE/nats" -a 127.0.0.1 -p 4222 -m 8222 \
      >"$STATE/logs/nats.log" 2>&1 &
    echo $! >"$STATE/nats.pid"
  fi
  wait_for nats curl -fsS "http://127.0.0.1:8222/healthz?js-enabled-only=true"

  if [ ! -f "$STATE/s3.pid" ] || ! kill -0 "$(cat "$STATE/s3.pid")" 2>/dev/null; then
    cat >"$STATE/s3.json" <<'JSON'
{"identities":[{"name":"dev","credentials":[{"accessKey":"minioadmin","secretKey":"minioadmin"}],"actions":["Admin","Read","Write","List","Tagging"]}]}
JSON
    nohup nix shell nixpkgs#seaweedfs -c weed server -dir="$STATE/s3" -ip=127.0.0.1 -s3 -s3.port=9000 \
      -s3.config="$STATE/s3.json" -master.port=9333 -volume.port=8380 -filer.port=8888 \
      >"$STATE/logs/s3.log" 2>&1 &
    echo $! >"$STATE/s3.pid"
  fi
  wait_for s3 curl -fsS -o /dev/null "http://127.0.0.1:9000/status"
  # Create the dev bucket (idempotent) with a SigV4-signed PUT; no AWS CLI needed.
  curl -fsS -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user minioadmin:minioadmin \
    -X PUT "http://127.0.0.1:9000/daimyo-dev" 2>/dev/null ||
    curl -fsS -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user minioadmin:minioadmin \
      "http://127.0.0.1:9000/daimyo-dev?list-type=2"
  status
}

down() {
  for svc in nats s3; do
    if [ -f "$STATE/$svc.pid" ]; then pkill -P "$(cat "$STATE/$svc.pid")" 2>/dev/null || true; kill "$(cat "$STATE/$svc.pid")" 2>/dev/null || true; rm -f "$STATE/$svc.pid"; fi
  done
  in_nix pg_ctl -D "$STATE/pg" stop -m fast >/dev/null 2>&1 || true
  echo "stopped (data kept in $STATE)"
}

status() {
  printf 'postgres %s\n' "$(in_nix pg_isready -h 127.0.0.1 -p 5432 >/dev/null 2>&1 && echo up || echo down)"
  printf 'nats     %s\n' "$(curl -fsS -o /dev/null http://127.0.0.1:8222/healthz 2>/dev/null && echo up || echo down)"
  printf 's3       %s\n' "$(curl -fsS -o /dev/null http://127.0.0.1:9000/status 2>/dev/null && echo up || echo down)"
}

env_vars() {
  cat <<'ENV'
export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@127.0.0.1:5432/daimyo
export DATABASE_URL=postgres://daimyo:daimyo@127.0.0.1:5432/daimyo
export DAIMYO_TEST_NATS_URL=nats://127.0.0.1:4222
export DAIMYO_TEST_S3_URL=http://127.0.0.1:9000
export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin AWS_DEFAULT_REGION=us-east-1
ENV
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  status) status ;;
  env) env_vars ;;
  *) echo "usage: $0 up|down|status|env" >&2; exit 2 ;;
esac
