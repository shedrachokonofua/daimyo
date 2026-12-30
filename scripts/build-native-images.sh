#!/bin/sh
# Compile once per commit even when the BuildKit service routes successive
# connections to different daemons. Keep only stripped binaries in the job.
set -eu

build() {
    buildctl --addr "$BUILDKIT_HOST" \
        --tlscacert "$BUILDKIT_TLS_CA_CERT" \
        --tlscert "$BUILDKIT_TLS_CLIENT_CERT" \
        --tlskey "$BUILDKIT_TLS_CLIENT_KEY" \
        build --frontend dockerfile.v0 --local dockerfile=. \
        --opt platform=linux/amd64 "$@"
}

# Use the job's private volume. The runner shares TMPDIR across pipelines.
output=$(mktemp -d "$CI_PROJECT_DIR/.native.XXXXXX")
trap 'rm -rf "$output"' EXIT
cache="type=registry,ref=$CI_REGISTRY_IMAGE/daimyo-server:buildcache"
set --
if [ "${CARGO_BUILD_JOBS+x}" ]; then
    set -- --opt "build-arg:CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS"
fi
build --local context=. --opt target=native-binaries \
    "$@" \
    --opt build-arg:DAIMYO_COOK=native \
    --opt "build-arg:MOLECULE_GIT_URL=$CI_SERVER_URL/so/molecule.git" \
    --opt "build-arg:DAIMYO_GIT_SHA=$CI_COMMIT_SHA" \
    --import-cache "$cache" --export-cache "$cache,mode=max" \
    --output "type=local,dest=$output"

publish() {
    target=$1
    image=$CI_REGISTRY_IMAGE/$2
    names=$image:$CI_COMMIT_SHA
    if [ "${CI_COMMIT_BRANCH:-}" = "$CI_DEFAULT_BRANCH" ]; then
        names=$names,$image:main
    fi
    if [ -n "${CI_COMMIT_TAG:-}" ]; then
        names=$names,$image:$CI_COMMIT_TAG
    fi
    # Override the per-binary builder stage with the local BuildKit export.
    # Supply no source tree, so packaging cannot silently compile again.
    build --local "context=$output" --local "native=$output" \
        --opt "context:builder-$target=local:native" --opt "target=$target" \
        --output "type=image,\"name=$names\",push=true"
}

publish server daimyo-server
publish ctl daimyoctl
# Isolated branch pipelines only publish the server and CLI at their SHA.
if [ "${CI_COMMIT_BRANCH:-}" = "$CI_DEFAULT_BRANCH" ] || [ -n "${CI_COMMIT_TAG:-}" ]; then
    publish sidecar daimyo-sidecar
fi
