#!/usr/bin/env bash
# On binary-only MRs, exercise the edited packages and any consumers, e.g.
# changes to the sidecar library also need Molecule's tests. Other pipelines
# retain the normal workspace / engine split.
set -euo pipefail

if [[ ${CI_PIPELINE_SOURCE:-} != merge_request_event || ${DAIMYO_BIN_TESTS:-} != 1 ]]; then
    exec cargo test --locked --no-fail-fast --workspace --exclude daimyo-engine
fi

# A shallow checkout may not contain the MR base. Fall back to all binaries.
base=${CI_MERGE_REQUEST_DIFF_BASE_SHA:-}
if [[ ! $base =~ ^[a-f0-9]{40}$ ]] ||
   ! git cat-file -e "$base^{tree}" 2>/dev/null ||
   ! changed=$(git diff --no-renames --name-only "$base" HEAD -- bins/ | cut -d/ -f2 | sort -u) ||
   [[ -z $changed ]]; then
    changed=$(printf '%s\n' bins/*/Cargo.toml | cut -d/ -f2)
fi
args=()
while IFS= read -r package; do
    if [[ ! -f bins/$package/Cargo.toml ]]; then exec cargo test --locked --no-fail-fast --workspace; fi
    args+=(-i "$package")
done <<<"$changed"
# CI runs on the same Linux target as the tests. Pick up dev dependencies
# too. Fail if Cargo cannot resolve a package instead of silently omitting it.
packages=$(cargo tree --workspace --locked --color never --prefix none "${args[@]}" |
    awk 'NF { print $1 }' | sort -u)
args=()
while IFS= read -r package; do
    args+=(-p "$package")
done <<<"$packages"
printf 'Testing affected packages: %s\n' "${args[*]}"
exec cargo test --locked --no-fail-fast "${args[@]}"
