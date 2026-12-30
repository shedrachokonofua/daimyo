#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
file="$work/cargo_jobs"
check() {
    local want=$1 got
    shift
    if ! got=$(env -i PATH="$PATH" "$@" bash scripts/ci-libtest-threads.sh "$file" 2>&1); then
        [[ $got == "Invalid libtest worker limit" ]] || { echo "$got" >&2; exit 1; }
        got=invalid
    fi
    if [[ $got != "$want" ]]; then
        echo "Expected $want libtest threads, got $got for $*" >&2
        exit 1
    fi
}

# The native workspace and nightly jobs have no explicit ceiling.
check 2
check 2 CARGO_BUILD_JOBS=8
check 2 CARGO_BUILD_JOBS=8 RUST_TEST_THREADS=16
check 1 CARGO_BUILD_JOBS=1
check 1 CARGO_BUILD_JOBS=8 RUST_TEST_THREADS=1
check invalid CARGO_BUILD_JOBS=0

# The engine suite has the same ceiling on both runners. Missing budget
# data still falls back to two. A smaller runner or user limit always wins.
engine() {
    local want=$1
    shift
    check "$want" LIBTEST_THREAD_LIMIT=4 "$@"
}
engine 2
engine 4 CI_PIPELINE_SOURCE=merge_request_event CI_COMMIT_REF_PROTECTED=false CARGO_BUILD_JOBS=8
engine 4 CI_PIPELINE_SOURCE=push CI_COMMIT_REF_PROTECTED=true CARGO_BUILD_JOBS=8
engine 1 CARGO_BUILD_JOBS=1
engine 3 CARGO_BUILD_JOBS=8 RUST_TEST_THREADS=3
engine 4 CARGO_BUILD_JOBS=8 RUST_TEST_THREADS=8

echo 6 > "$file"
check 2
engine 4
engine 2 CARGO_BUILD_JOBS=2
engine 1 RUST_TEST_THREADS=1
check invalid CARGO_BUILD_JOBS=-1
check invalid RUST_TEST_THREADS=bad
check invalid LIBTEST_THREAD_LIMIT=2.5
check invalid LIBTEST_THREAD_LIMIT=0
echo 3 > "$file"
engine 3 CARGO_BUILD_JOBS=8
engine 3 CARGO_BUILD_JOBS=8 CI_COMMIT_REF_PROTECTED=true
check 2 CARGO_BUILD_JOBS=8
for invalid in "" 0 09 bad; do
    echo "$invalid" > "$file"
    check invalid CARGO_BUILD_JOBS=8
done
echo "libtest thread budget checks passed"
