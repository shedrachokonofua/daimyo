#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
file="$work/cargo_jobs"
check() {
    local want=$1 got
    shift
    if ! got=$(env -i PATH="$PATH" CI_PIPELINE_SOURCE=merge_request_event CI_COMMIT_REF_PROTECTED=false \
        MR_TEST_THREAD_LIMIT=4 "$@" bash scripts/ci-libtest-threads.sh "$file" 2>&1); then
        [[ $got == "Invalid libtest worker limit" ]] || { echo "$got" >&2; exit 1; }
        got=invalid
    fi
    if [[ $got != "$want" ]]; then
        echo "Expected $want libtest threads, got $got for $*" >&2
        exit 1
    fi
}

# No budget file, including the observed rootless MR executor.
check 2
check 4 CARGO_BUILD_JOBS=8
check 1 CARGO_BUILD_JOBS=1
check 2 CARGO_BUILD_JOBS=16 MR_TEST_THREAD_LIMIT=
check 2 CARGO_BUILD_JOBS=8 CI_COMMIT_REF_PROTECTED=true
check 2 CARGO_BUILD_JOBS=8 CI_COMMIT_REF_PROTECTED=
check 2 CARGO_BUILD_JOBS=8 CI_PIPELINE_SOURCE=push
check 3 CARGO_BUILD_JOBS=8 RUST_TEST_THREADS=3
check invalid CARGO_BUILD_JOBS=0

echo 6 > "$file"
check 4
check 2 CARGO_BUILD_JOBS=2
check 1 RUST_TEST_THREADS=1
check invalid CARGO_BUILD_JOBS=-1
check invalid RUST_TEST_THREADS=bad
check invalid MR_TEST_THREAD_LIMIT=2.5
echo 3 > "$file"
check 3 CARGO_BUILD_JOBS=8
check 2 CARGO_BUILD_JOBS=8 CI_COMMIT_REF_PROTECTED=true
for invalid in "" 0 09 bad; do
    echo "$invalid" > "$file"
    check invalid CARGO_BUILD_JOBS=8
done
echo "libtest thread budget checks passed"
