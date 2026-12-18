#!/usr/bin/env bash
# A PG-19 aether-postgres database with pg_cedar, pg_lattice and pg_loro
# for running the data-store tests live (#21-#26). Prints the environment
# to export; the tests then exercise the extension paths instead of the
# plain-PostgreSQL ones:
#
#   eval "$(deploy/dev/pg19-live.sh)"
#   cargo test -p daimyo-engine --test swarms
#   cargo test -p daimyo-api --test mcp -- state_and_doc
#
# Needs docker (Colima: DOCKER_HOST=unix://$HOME/.colima/docker.sock),
# the aether-postgres:19.0 image, psql and openssl. Idempotent: an
# existing container is reused. Override with PG19_NAME / PG19_PORT /
# PG19_IMAGE / PG19_KEY_DIR. PG19_EXTERNAL=1 with PG19_HOST uses a server
# already running there (CI: a service whose `postgres` role trusts the
# network) instead of docker.
set -euo pipefail

name=${PG19_NAME:-daimyo-pg19}
port=${PG19_PORT:-55433}
image=${PG19_IMAGE:-aether-postgres:19.0}
keys=${PG19_KEY_DIR:-${TMPDIR:-/tmp}/daimyo-pg19-keys}
host=${PG19_HOST:-127.0.0.1}
url="postgres://daimyo:daimyo@${host}:${port}"

if [ "${PG19_EXTERNAL:-}" = 1 ]; then
  superuser() { psql -qX -v ON_ERROR_STOP=1 -U postgres -h "$host" -p "$port" -d postgres; }
else
  superuser() { docker exec -i "$name" psql -qX -v ON_ERROR_STOP=1 -U postgres -h 127.0.0.1 -d postgres; }
  if ! docker inspect "$name" >/dev/null 2>&1; then
    docker run -d --name "$name" -p "127.0.0.1:${port}:5432" --entrypoint bash "$image" -c \
      'set -e; export PGDATA=/tmp/pgdata; initdb -U postgres --auth=trust >/tmp/initdb.log
       echo "host all all 0.0.0.0/0 scram-sha-256" >> $PGDATA/pg_hba.conf
       exec postgres -c listen_addresses=* -c max_connections=400 \
         -c shared_preload_libraries=pg_cedar,pg_lattice,pg_loro -c pg_loro.worker_database=daimyo' \
      >/dev/null
  elif [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ]; then
    docker start "$name" >/dev/null
  fi
  until docker exec "$name" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1; do sleep 1; done
fi

superuser >/dev/null <<'SQL'
SELECT 'CREATE ROLE daimyo LOGIN SUPERUSER PASSWORD ''daimyo'''
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'daimyo') \gexec
SELECT 'CREATE DATABASE daimyo OWNER daimyo'
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'daimyo') \gexec
SQL
psql -qX -v ON_ERROR_STOP=1 "${url}/daimyo" -f "$(dirname "$0")/initdb.sql" >/dev/null

# Test databases copy template1: the extensions and the pg_cedar instance
# and issuer live there. The test role connects as `daimyo`, the engine
# as `daimyo_engine`: both may broker.
mkdir -p "$keys"
if [ ! -f "$keys/issuer.pem" ]; then
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
    -pkeyopt ec_param_enc:named_curve -out "$keys/issuer.pem" 2>/dev/null
fi
openssl pkey -in "$keys/issuer.pem" -pubout -out "$keys/issuer.pub" 2>/dev/null
psql -qX -v ON_ERROR_STOP=1 -v pub="$(cat "$keys/issuer.pub")" "${url}/template1" >/dev/null <<'SQL'
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pg_cedar;
CREATE EXTENSION IF NOT EXISTS pg_lattice;
CREATE EXTENSION IF NOT EXISTS pg_loro;
SELECT cedar.register_instance('daimyo-db', ARRAY['daimyo_engine', 'daimyo']);
SELECT cedar.register_issuer('daimyo', 'daimyo-1', 'ES256', :'pub', now() + interval '1 year', true);
SQL
# The test template is rebuilt from template1 on next use.
psql -qX "${url}/daimyo" -c 'SET client_min_messages = warning' -c 'DROP DATABASE IF EXISTS daimyo_test_template' >/dev/null

cat <<ENV
export DAIMYO_TEST_DATABASE_URL=${url}/daimyo
export DAIMYO_PG_CEDAR_KEY_FILE=${keys}/issuer.pem
export DAIMYO_PG_CEDAR_KID=daimyo-1
export DAIMYO_PG_CEDAR_ISSUER=daimyo
export DAIMYO_PG_CEDAR_AUDIENCE=daimyo-db
ENV
