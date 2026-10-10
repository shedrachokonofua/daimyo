#!/bin/sh
# The S3 credentials must never render into a ConfigMap: `accessKeyId` /
# `secretAccessKey` used to sit in clear text in the `daimyo-config`
# ConfigMap's `[storage]` section. Now only non-secret storage settings
# (endpoint, region) render there; the server reads the credentials from the
# `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars, which the chart
# injects from the existing Secret named in `secrets.s3`.
#
#   sh deploy/helm/storage-secret-test.sh
#
# POSIX sh + awk + helm, so it runs in the `alpine/helm` CI image.
set -eu
chart="$(cd "$(dirname "$0")" && pwd)/daimyo"
values_dev="$chart/values-dev.yaml"
values_e2e="$chart/values-e2e.yaml"
failures=0
fail() {
  printf '%s\n' "$1" >&2
  failures=$((failures + 1))
}
# Rendered daimyo.toml body from the daimyo-config ConfigMap.
toml() {
  helm template rel "$chart" --namespace daimyo-system \
    --show-only templates/configmap.yaml "$@" |
    awk '/^  daimyo.toml: \|$/ { intoml = 1; next } /^---$/ { intoml = 0; next } intoml { print }'
}
# Rendered server Deployment + migrate Job manifests (the Job renders only
# when `migrate.enabled`; helm 3 errors on --show-only for an empty file,
# so fall back to the full render filtered to the Job kind).
workloads() {
  helm template rel "$chart" --namespace daimyo-system \
    --show-only templates/deployment.yaml "$@"
  helm template rel "$chart" --namespace daimyo-system "$@" 2>/dev/null |
    awk '/^kind: Job$/ { injob = 1 } /^---$/ { injob = 0 } injob { print }'
}
# The daimyo-config ConfigMap document (the leak surface: only non-secret
# storage settings may render there). Other ConfigMaps (dev-postgres initdb
# with its documented throwaway password, the nats subchart) are out of scope.
daimyoconfig() {
  helm template rel "$chart" --namespace daimyo-system "$@" |
    awk 'BEGIN { kind = ""; name = "" } /^kind: / { kind = $2; next } /^  name: / && name == "" { name = $2; next } /^---$/ { kind = ""; name = ""; skip = 0; next } kind == "ConfigMap" && name == "rel-daimyo-config" { print }'
}
# The `name: <VAR>` env entry plus its valueFrom block (5 lines hold
# valueFrom:/secretKeyRef:/name:/key:).
env_ref() {
  printf '%s\n' "$1" | grep -A5 -- "name: $2" || true
}
check_values() {
  label="$1"
  secret="$2"
  shift 2
  body="$(toml "$@")"
  if [ -z "$body" ]; then
    fail "$label: no daimyo.toml rendered in daimyo-config"
    return
  fi
  for field in 'endpoint = ' 'region = '; do
    case "$body" in
      *"$field"*) ;;
      *) fail "$label: [storage] lost non-secret '${field%= }': $body" ;;
    esac
  done
  if printf '%s\n' "$body" | grep -qi 'accesskey\|secretaccess\|minioadmin\|aws_access_key\|aws_secret_access'; then
    fail "$label: daimyo.toml leaks a credential: $body"
  fi
  cms="$(daimyoconfig "$@")"
  if printf '%s\n' "$cms" | grep -qi 'accesskey\|secretaccess\|minioadmin\|aws_access_key\|aws_secret_access'; then
    fail "$label: daimyo-config ConfigMap leaks a credential: $cms"
  fi
  wl="$(workloads "$@")"
  for var in AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY; do
    ref="$(env_ref "$wl" "$var")"
    missing=""
    for want in 'secretKeyRef:' "name: $secret" "key: $var"; do
      case "$ref" in
        *"$want"*) ;;
        *) missing="$missing [$want]" ;;
      esac
    done
    [ -z "$missing" ] || fail "$label: $var not from Secret $secret (missing:$missing block: $ref)"
  done
}
check_values "default values" "daimyo-s3"
check_values "values-dev.yaml" "daimyo-s3" -f "$values_dev"
check_values "values-e2e.yaml" "daimyo-e2e-s3" -f "$values_e2e"
# E2E still delivers the static minio creds, but only inside the Secret the
# script creates — never in any rendered manifest.
e2e_full="$(helm template rel "$chart" --namespace daimyo-system -f "$values_e2e")"
if printf '%s\n' "$e2e_full" | grep -q 'minioadmin'; then
  fail "values-e2e.yaml: 'minioadmin' appears in the render (must live only in the daimyo-e2e-s3 Secret)"
fi
# `extraEnv` still merges alongside the injected AWS vars.
extra="$(helm template rel "$chart" --namespace daimyo-system \
  --show-only templates/deployment.yaml \
  --set 'extraEnv[0].name=FOO' --set 'extraEnv[0].value=bar' | grep -A3 -- 'name: FOO' || true)"
case "$extra" in
  *'value: bar'*) ;;
  *) fail "extraEnv entry lost (block: $extra)" ;;
esac
# Passing storage credentials as values must be impossible: the template
# fails loudly instead of rendering (or ignoring) them.
if helm template rel "$chart" --namespace daimyo-system \
    --set 'config.storage.accessKeyId=leak' >/dev/null 2>&1; then
  fail "config.storage.accessKeyId is still accepted as a value (must be rejected)"
fi
if helm template rel "$chart" --namespace daimyo-system \
    --set 'config.storage.secretAccessKey=leak' >/dev/null 2>&1; then
  fail "config.storage.secretAccessKey is still accepted as a value (must be rejected)"
fi
if [ "$failures" -ne 0 ]; then
  printf '%s assertion(s) failed\n' "$failures" >&2
  exit 1
fi
echo "storage-secret-test: ok"
