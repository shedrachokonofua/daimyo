#!/usr/bin/env bash
# Dev stack without Docker (Coder workspaces): PostgreSQL 17 with pgvector, NATS
# JetStream and a SeaweedFS S3 gateway as user processes from nixpkgs, on the
# same ports and credentials as deploy/dev/compose.yaml.
#
# Cluster mode (DAIMYO_DEV_SERVICES=cluster) runs those services in the cluster
# instead, from deploy/dev/k8s (kustomize) in namespace daimyo-dev. `up` applies
# them and waits for the rollouts, `down` deletes them, and `env` prints the
# same variable names pointed at the ClusterIP services. The workspace pod's
# ServiceAccount (default, namespace coder) holds the Role that allows this;
# kubectl uses its mounted token, so no kubeconfig is needed.
#
# Set the variable in the workspace shell profile (~/.profile and ~/.bashrc) so
# `eval "$(scripts/dev-native.sh env)"` — including the flake dev-shell hook —
# keeps working unchanged:
#
#   export DAIMYO_DEV_SERVICES=cluster
#
# S3 credentials are generated once into the daimyo-dev-s3 Secret and never
# committed; `env` reads them back with kubectl. A worktree on an older
# checkout can source this script directly:
#
#   eval "$(DAIMYO_DEV_SERVICES=cluster ~/src/daimyo-wt-devsvc/scripts/dev-native.sh env)"
#
#   scripts/dev-native.sh up | down | status | env
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${DAIMYO_DEV_STATE:-$HOME/.local/share/daimyo-dev}"
NS=daimyo-dev
PG_HOST="daimyo-dev-pg.${NS}.svc.cluster.local"
NATS_CLUSTER_URL="tls://aether-nats.events.svc.cluster.local:4222"
NATS_TLS_SECRET="daimyo-dev-nats-tls"
S3_HOST="daimyo-dev-s3.${NS}.svc.cluster.local"
# PostgreSQL comes from this repo's flake, which adds pgvector to it.
PKGS=("$ROOT#postgres" nixpkgs#nats-server nixpkgs#seaweedfs)

in_nix() { nix shell "${PKGS[@]}" -c "$@"; }

cluster_mode() { [ "${DAIMYO_DEV_SERVICES:-}" = "cluster" ]; }

# Creates the dev bucket at the S3 endpoint `$1` with key `$2` and secret `$3`
# (idempotent: an existing bucket is confirmed by a listing), with a
# SigV4-signed request, so no AWS CLI is needed. The cluster store keeps its
# data in an emptyDir, so every `env` re-runs this instead of trusting the
# one-time init Job.
ensure_bucket() {
  local url="$1" key="$2" secret="$3"
  curl -fsS -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user "$key:$secret" \
    -X PUT "$url/daimyo-dev" 2>/dev/null ||
    curl -fsS -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user "$key:$secret" \
      "$url/daimyo-dev?list-type=2"
}

wait_for() { # name, command...
  local name="$1"; shift
  for _ in $(seq 1 60); do "$@" >/dev/null 2>&1 && return 0; sleep 0.5; done
  echo "$name did not become ready; see $STATE/logs" >&2
  return 1
}

ensure_s3_secret() {
  if kubectl get secret -n "$NS" daimyo-dev-s3 >/dev/null 2>&1; then
    return 0
  fi
  local key secret
  key="$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')"
  secret="$(od -An -tx1 -N24 /dev/urandom | tr -d ' \n')"
  kubectl create secret generic daimyo-dev-s3 -n "$NS" \
    --from-literal=AWS_ACCESS_KEY_ID="$key" \
    --from-literal=AWS_SECRET_ACCESS_KEY="$secret" \
    --from-literal=AWS_DEFAULT_REGION=us-east-1 >/dev/null
}

cluster_up() {
  ensure_s3_secret
  { cat "$ROOT/deploy/dev/initdb.sql"; echo; cat "$ROOT/deploy/dev/k8s/createdb.sql"; } \
    >"$ROOT/deploy/dev/k8s/.init.sql"
  kubectl create configmap daimyo-dev-pg-init -n "$NS" \
    --from-file=10-daimyo-roles.sql="$ROOT/deploy/dev/k8s/.init.sql" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  rm -f "$ROOT/deploy/dev/k8s/.init.sql"
  kubectl apply -k "$ROOT/deploy/dev/k8s" -n "$NS"
  kubectl rollout status statefulset/daimyo-dev-pg -n "$NS" --timeout=300s
  kubectl rollout status statefulset/daimyo-dev-s3 -n "$NS" --timeout=180s
  kubectl get secret -n "$NS" "$NATS_TLS_SECRET" >/dev/null || {
    echo "missing $NATS_TLS_SECRET Secret in $NS (provisioned by aether daimyo_dev.tf)" >&2
    return 1
  }
  kubectl delete job -n "$NS" daimyo-dev-s3-init --ignore-not-found
  kubectl apply -k "$ROOT/deploy/dev/k8s" -n "$NS"
  kubectl wait -n "$NS" --for=condition=complete job/daimyo-dev-s3-init --timeout=180s
  status
}

cluster_down() {
  kubectl delete -k "$ROOT/deploy/dev/k8s" -n "$NS" --ignore-not-found
  echo "deleted the dev services in namespace $NS (the daimyo-dev-s3 Secret is kept)"
}
up() {
  if cluster_mode; then
    cluster_up
    return
  fi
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
  ensure_bucket http://127.0.0.1:9000 minioadmin minioadmin
  status
}

down() {
  if cluster_mode; then
    cluster_down
    return
  fi
  for svc in nats s3; do
    if [ -f "$STATE/$svc.pid" ]; then pkill -P "$(cat "$STATE/$svc.pid")" 2>/dev/null || true; kill "$(cat "$STATE/$svc.pid")" 2>/dev/null || true; rm -f "$STATE/$svc.pid"; fi
  done
  in_nix pg_ctl -D "$STATE/pg" stop -m fast >/dev/null 2>&1 || true
  echo "stopped (data kept in $STATE)"
}

status() {
  if cluster_mode; then
    printf 'mode     cluster\n'
    printf 'nats     shared (%s)\n' "$NATS_CLUSTER_URL"
    kubectl get pods -n "$NS" -l 'app in (daimyo-dev-pg,daimyo-dev-s3)' --no-headers 2>/dev/null ||
      echo "no dev pods in $NS"
    return
  fi
  printf 'postgres %s\n' "$(in_nix pg_isready -h 127.0.0.1 -p 5432 >/dev/null 2>&1 && echo up || echo down)"
  printf 'nats     %s\n' "$(curl -fsS -o /dev/null http://127.0.0.1:8222/healthz 2>/dev/null && echo up || echo down)"
  printf 's3       %s\n' "$(curl -fsS -o /dev/null http://127.0.0.1:9000/status 2>/dev/null && echo up || echo down)"
}

env_vars() {
  if cluster_mode; then
    local key secret
    key="$(kubectl get secret -n "$NS" daimyo-dev-s3 -o jsonpath='{.data.AWS_ACCESS_KEY_ID}' | base64 -d)"
    secret="$(kubectl get secret -n "$NS" daimyo-dev-s3 -o jsonpath='{.data.AWS_SECRET_ACCESS_KEY}' | base64 -d)"
    if [ -z "$key" ] || [ -z "$secret" ]; then
      echo "daimyo-dev-s3 Secret is missing; run scripts/dev-native.sh up first" >&2
      return 1
    fi
    if ! ensure_bucket "http://${S3_HOST}:9000" "$key" "$secret"; then
      echo "the dev bucket daimyo-dev could not be created at ${S3_HOST}; run scripts/dev-native.sh up" >&2
      return 1
    fi
    local tls_dir="$STATE/nats-tls"
    mkdir -p "$tls_dir"
    chmod 700 "$tls_dir"
    if ! kubectl get secret -n "$NS" "$NATS_TLS_SECRET" >/dev/null 2>&1; then
      echo "$NATS_TLS_SECRET Secret is missing in $NS (provisioned by aether daimyo_dev.tf)" >&2
      return 1
    fi
    kubectl get secret -n "$NS" "$NATS_TLS_SECRET" -o jsonpath='{.data.ca\.crt}' | base64 -d >"$tls_dir/ca.crt"
    kubectl get secret -n "$NS" "$NATS_TLS_SECRET" -o jsonpath='{.data.tls\.crt}' | base64 -d >"$tls_dir/tls.crt"
    (umask 077; kubectl get secret -n "$NS" "$NATS_TLS_SECRET" -o jsonpath='{.data.tls\.key}' | base64 -d >"$tls_dir/tls.key")
    cat <<EOF
export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@${PG_HOST}:5432/daimyo
export DATABASE_URL=postgres://daimyo:daimyo@${PG_HOST}:5432/daimyo
export DAIMYO_TEST_NATS_URL=${NATS_CLUSTER_URL}
export DAIMYO_TEST_NATS_CA_FILE=${tls_dir}/ca.crt
export DAIMYO_TEST_NATS_CLIENT_CERT_FILE=${tls_dir}/tls.crt
export DAIMYO_TEST_NATS_CLIENT_KEY_FILE=${tls_dir}/tls.key
export DAIMYO_TEST_S3_URL=http://${S3_HOST}:9000
export AWS_ACCESS_KEY_ID=${key}
export AWS_SECRET_ACCESS_KEY=${secret}
export AWS_DEFAULT_REGION=us-east-1
EOF
    return
  fi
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
