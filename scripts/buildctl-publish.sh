#!/bin/sh
# BuildKit retries a failed registry push in the original session. Once that
# session is gone, a new solve is needed to reattach registry credentials.
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# POSIX pipelines return tee's exit code. Save buildctl's separately.
(
    status=0
    buildctl "$@" 2>&1 || status=$?
    echo "$status" > "$tmp/status"
) | tee "$tmp/log"
status=$(cat "$tmp/status")
if [ "$status" -ne 0 ]; then
    if grep -q 'failed to push .*no active session for .*context deadline exceeded' "$tmp/log"; then
        echo 'BuildKit lost the registry session. Retrying publication once in a fresh session.' >&2
        buildctl "$@"
    else
        exit "$status"
    fi
fi
