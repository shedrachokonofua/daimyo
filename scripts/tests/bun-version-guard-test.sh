#!/usr/bin/env bash
# Unit tests for scripts/bun-version-guard.sh (no Docker or network required).
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/../.." && pwd)"
shim="${repo_root}/scripts/bun-version-guard.sh"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

bun_root="${tmp}/opt/bun"
mkdir -p "${bun_root}/1.3.14/bin" "${bun_root}/1.4.5/bin"
printf '1.3.14\n' > "${bun_root}/default-version"

for v in 1.3.14 1.4.5; do
    cat > "${bun_root}/${v}/bin/bun" <<EOF
#!/bin/sh
printf 'bun=%s cwd=%s args=%s\n' '${v}' "\$PWD" "\$*"
EOF
    chmod 0755 "${bun_root}/${v}/bin/bun"
done

export DAIMYO_BUN_ROOT="${bun_root}"
unset DAIMYO_BUN_DEFAULT

fail() {
    printf 'FAIL: %s\n' "$1" >&2
    exit 1
}

assert_contains() {
    local haystack="$1" needle="$2" label="$3"
    case "$haystack" in
        *"$needle"*) ;;
        *) fail "${label}: expected '${needle}' in '${haystack}'" ;;
    esac
}

run_in() {
    local dir="$1"
    shift
    (cd "$dir" && sh "$shim" "$@")
}

# 1. No pin -> uses default-version (1.3.14).
mkdir -p "${tmp}/unpinned"
out="$(run_in "${tmp}/unpinned" --version)"
assert_contains "$out" "bun=1.3.14" "unpinned uses default"

# 2. Matching packageManager -> runs 1.3.14.
mkdir -p "${tmp}/match-pm"
printf '{"packageManager":"bun@1.3.14"}\n' > "${tmp}/match-pm/package.json"
out="$(run_in "${tmp}/match-pm" run test)"
assert_contains "$out" "bun=1.3.14" "matching packageManager"
assert_contains "$out" "args=run test" "forwards args"

# 3. Matching packageManager with +sha256 metadata -> strips metadata.
mkdir -p "${tmp}/match-meta"
printf '{"packageManager":"bun@1.3.14+sha256.deadbeef"}\n' > "${tmp}/match-meta/package.json"
out="$(run_in "${tmp}/match-meta" test)"
assert_contains "$out" "bun=1.3.14" "metadata stripped"

# 4. Matching alternate installed version (1.4.5) -> selects 1.4.5.
mkdir -p "${tmp}/match-alt"
printf '{"packageManager":"bun@1.4.5"}\n' > "${tmp}/match-alt/package.json"
out="$(run_in "${tmp}/match-alt" --version)"
assert_contains "$out" "bun=1.4.5" "selects matching installed version"

# 5. Mismatched packageManager -> fails loudly instead of silently passing.
mkdir -p "${tmp}/mismatch-pm"
printf '{"packageManager":"bun@1.9.9"}\n' > "${tmp}/mismatch-pm/package.json"
if err="$(run_in "${tmp}/mismatch-pm" test 2>&1)"; then
    fail "mismatch-pm should have failed, got: ${err}"
fi
assert_contains "$err" "repo requires bun 1.9.9" "mismatch names required version"
assert_contains "$err" "1.3.14" "mismatch names installed version"
assert_contains "$err" "refusing to run a mismatched Bun" "mismatch explains refusal"

# 6. Non-bun packageManager -> ignores and uses default.
mkdir -p "${tmp}/pnpm-repo"
printf '{"packageManager":"pnpm@9.15.0"}\n' > "${tmp}/pnpm-repo/package.json"
out="$(run_in "${tmp}/pnpm-repo" --version)"
assert_contains "$out" "bun=1.3.14" "ignores non-bun packageManager"

# 7. .bun-version supports bare, v-prefix, and bun-v prefix.
mkdir -p "${tmp}/bv-bare" "${tmp}/bv-v" "${tmp}/bv-bunv" "${tmp}/bv-miss"
printf '1.3.14\n' > "${tmp}/bv-bare/.bun-version"
printf 'v1.4.5\n' > "${tmp}/bv-v/.bun-version"
printf 'bun-v1.3.14\n' > "${tmp}/bv-bunv/.bun-version"
printf '1.2.3\n' > "${tmp}/bv-miss/.bun-version"
assert_contains "$(run_in "${tmp}/bv-bare" --version)" "bun=1.3.14" ".bun-version bare"
assert_contains "$(run_in "${tmp}/bv-v" --version)" "bun=1.4.5" ".bun-version v prefix"
assert_contains "$(run_in "${tmp}/bv-bunv" --version)" "bun=1.3.14" ".bun-version bun-v prefix"
if err="$(run_in "${tmp}/bv-miss" --version 2>&1)"; then
    fail "bv-miss should have failed, got: ${err}"
fi
assert_contains "$err" "repo requires bun 1.2.3" ".bun-version mismatch"

# 8. Nested subdirectory inherits repo root pin, and stops at .git boundary.
mkdir -p "${tmp}/outer/inner/apps/web"
printf '{"packageManager":"bun@1.9.9"}\n' > "${tmp}/outer/package.json"
mkdir -p "${tmp}/outer/inner/.git"
out="$(run_in "${tmp}/outer/inner/apps/web" test)"
assert_contains "$out" "bun=1.3.14" "stops at .git boundary"

printf '{"packageManager":"bun@1.4.5"}\n' > "${tmp}/outer/inner/package.json"
out="$(run_in "${tmp}/outer/inner/apps/web" test)"
assert_contains "$out" "bun=1.4.5" "inherits enclosing repo root pin"

# 9. --cwd / --cwd= / -C resolve from target directory.
mkdir -p "${tmp}/caller/sub"
printf '{"packageManager":"bun@1.4.5"}\n' > "${tmp}/caller/sub/package.json"
assert_contains "$(run_in "${tmp}/caller" run --cwd sub build)" "bun=1.4.5" "run --cwd dir"
assert_contains "$(run_in "${tmp}/caller" --cwd=sub test)" "bun=1.4.5" "--cwd=dir"
assert_contains "$(run_in "${tmp}/caller" -C sub test)" "bun=1.4.5" "-C dir"

# 10. Script's own --cwd argument after script name is NOT misread.
mkdir -p "${tmp}/script-owner" "${tmp}/other-target"
printf '{"packageManager":"bun@1.3.14"}\n' > "${tmp}/script-owner/package.json"
printf '{"packageManager":"bun@1.9.9"}\n' > "${tmp}/other-target/package.json"
out="$(run_in "${tmp}/script-owner" run myscript --cwd "${tmp}/other-target")"
assert_contains "$out" "bun=1.3.14" "ignores --cwd after script name"

# 11. Invalid path-traversal version string is rejected.
mkdir -p "${tmp}/evil"
printf '../1.4.5\n' > "${tmp}/evil/.bun-version"
if err="$(run_in "${tmp}/evil" --version 2>&1)"; then
    fail "evil version should have failed, got: ${err}"
fi
assert_contains "$err" "invalid pinned bun version" "rejects path traversal version"

# 12. Missing default-version fails loudly.
mkdir -p "${tmp}/empty-root"
if err="$(DAIMYO_BUN_ROOT="${tmp}/empty-root" run_in "${tmp}/unpinned" --version 2>&1)"; then
    fail "empty-root should have failed, got: ${err}"
fi
assert_contains "$err" "no default Bun version configured" "missing default fails loudly"

printf 'ok bun-version-guard tests (12/12)\n'
