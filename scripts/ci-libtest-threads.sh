#!/usr/bin/env bash
# Only measured, unprotected MR suites opt into more than two libtest threads.
set -euo pipefail
threads=2
if [[ ${CI_PIPELINE_SOURCE:-} == merge_request_event && ${CI_COMMIT_REF_PROTECTED:-} == false ]]; then
    threads=${MR_TEST_THREAD_LIMIT:-2}
fi

# Rootless jobs can see an empty /run/build-budget mount. The runner also
# supplies its budget at job start. Honor the smaller value when both exist.
file=${1:-/run/build-budget/cargo_jobs}
budget=${CARGO_BUILD_JOBS:-2}
if [[ -f $file ]]; then
    budget=$(cat "$file")
fi
for limit in "$threads" "$budget" "${CARGO_BUILD_JOBS:-$budget}" "${RUST_TEST_THREADS:-$threads}"; do
    if [[ ! $limit =~ ^[1-9][0-9]*$ ]]; then
        echo "Invalid libtest worker limit" >&2
        exit 1
    fi
    if (( limit < threads )); then threads=$limit; fi
done
echo "$threads"
