#!/usr/bin/env bash
# Each measured suite selects a ceiling. The workspace defaults to two.
set -euo pipefail
threads=${LIBTEST_THREAD_LIMIT:-2}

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
