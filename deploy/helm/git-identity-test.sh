#!/bin/sh
# Orgs with `spec.git.identity: perAgent` need the server-scoped GitLab
# administrator token (spec §9.1): the server mints one GitLab user per agent
# and a PAT per task. The chart must render that reference into the `[git]`
# section as `[git.adminTokenSecret]` — the server's `GitSection` denies
# unknown fields, so any other spelling fails startup. The section is absent
# by default: an org on the `orgToken` identity never reads it.
#
#   sh deploy/helm/git-identity-test.sh
#
# POSIX sh + awk + helm, so it runs in the `alpine/helm` CI image.
set -eu
chart="$(cd "$(dirname "$0")" && pwd)/daimyo"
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
# Set: the reference renders in full, as its own subtable.
set_ref="$(toml --set config.git.adminTokenSecret.path=daimyo/gitlab-admin \
  --set config.git.adminTokenSecret.key=token)"
case "$set_ref" in
  *'[git.adminTokenSecret]'*) ;;
  *) fail "config.git.adminTokenSecret: subtable did not render (got: $set_ref)" ;;
esac
case "$set_ref" in
  *'path = "daimyo/gitlab-admin"'*'key = "token"'*) ;;
  *) fail "config.git.adminTokenSecret: path/key did not render (got: $set_ref)" ;;
esac
# The base URL stays in the `[git]` table itself, never inside the subtable.
case "$set_ref" in
  *'[git]'*'defaultBaseUrl = "https://gitlab.home.shdr.ch"'*) ;;
  *) fail "config.git: defaultBaseUrl missing beside adminTokenSecret (got: $set_ref)" ;;
esac
# Unset: the default render carries no reference and no empty subtable.
default_toml="$(toml)"
case "$default_toml" in
  *adminTokenSecret*) fail "default values render a git admin token reference" ;;
esac
# A reference without `path` or `key` is an unusable config: fail loudly at
# render time instead of letting the server refuse to start.
if helm template rel "$chart" --namespace daimyo-system \
    --set config.git.adminTokenSecret.key=token >/dev/null 2>&1; then
  fail "config.git.adminTokenSecret without path renders (must be rejected)"
fi
if helm template rel "$chart" --namespace daimyo-system \
    --set config.git.adminTokenSecret.path=daimyo/gitlab-admin >/dev/null 2>&1; then
  fail "config.git.adminTokenSecret without key renders (must be rejected)"
fi
if [ "$failures" -ne 0 ]; then
  printf '%s assertion(s) failed\n' "$failures" >&2
  exit 1
fi
echo "git-identity-test: ok"
