#!/bin/sh
# Exercise the release job without contacting a daemon or registry.
set -eu
cd "$(dirname "$0")/../.."
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
export PATH="$fixture:$PATH" CI_PROJECT_DIR="$fixture" CI_DEFAULT_BRANCH=main
export CI_SERVER_URL=https://example.invalid CI_REGISTRY_IMAGE=example.invalid/daimyo
export CI_COMMIT_SHA=deadbeef BUILDKIT_HOST=unused BUILDKIT_TLS_CA_CERT=unused
export BUILDKIT_TLS_CLIENT_CERT=unused BUILDKIT_TLS_CLIENT_KEY=unused

cat > "$fixture/buildctl" <<'STUB'
#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$CI_PROJECT_DIR/log"
for arg in "$@"; do
    case "$arg" in
        "target=${FAIL_TARGET:-none}") exit 1 ;;
    esac
done
STUB
chmod +x "$fixture/buildctl"

verify() {
    : > "$fixture/log"
    CI_COMMIT_BRANCH=$1 CI_COMMIT_TAG=$2 sh scripts/build-native-images.sh
    [ "$(wc -l < "$fixture/log")" -eq "$3" ]
    grep -F 'target=native-binaries' "$fixture/log" | grep -F 'DAIMYO_COOK=native' | grep -F "DAIMYO_GIT_SHA=$CI_COMMIT_SHA" | grep -Fq 'type=local,dest='
    if [ "${CARGO_BUILD_JOBS+x}" ]; then
        [ "$(grep -c 'build-arg:CARGO_BUILD_JOBS=' "$fixture/log")" -eq 1 ]
        grep -F 'target=native-binaries' "$fixture/log" | grep -Fq -- "--opt build-arg:CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS "
    elif grep -Fq 'build-arg:CARGO_BUILD_JOBS=' "$fixture/log"; then
        echo 'unexpected job limit without a runner budget' >&2
        exit 1
    fi
    for pair in server:daimyo-server ctl:daimyoctl sidecar:daimyo-sidecar; do
        if [ "$3" -eq 3 ] && [ "$pair" = sidecar:daimyo-sidecar ]; then continue; fi
        target=${pair%:*}
        image=$CI_REGISTRY_IMAGE/${pair#*:}
        tags=$image:$CI_COMMIT_SHA
        if [ -n "$4" ]; then tags=$tags,$image:$4; fi
        grep -F "context:builder-$target=local:native" "$fixture/log" |
            grep -F "target=$target " | grep -Fq "type=image,\"name=$tags\",push=true"
    done
}

unset CARGO_BUILD_JOBS
verify main '' 4 main
CARGO_BUILD_JOBS=3 verify '' v1.0 4 v1.0
export CARGO_BUILD_JOBS=1
verify feature '' 3 ''
: > "$fixture/log"
if CI_COMMIT_BRANCH=main CI_COMMIT_TAG='' FAIL_TARGET=native-binaries sh scripts/build-native-images.sh; then
    echo 'release continued after a failed compile' >&2
    exit 1
fi
[ "$(wc -l < "$fixture/log")" -eq 1 ]
[ -z "$(find "$fixture" -name '.native.*')" ]
