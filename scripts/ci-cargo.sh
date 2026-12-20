#!/usr/bin/env bash
# Reuse a Cargo workspace on the runner's existing CI disk. The checkout in
# /ci/builds is a fresh emptyDir, so even unchanged files have new mtimes.
set -euo pipefail

case "${1:-}" in
    build) args=(build --workspace --locked) ;;
    clippy) args=(clippy --workspace --all-targets --locked -- -D warnings) ;;
    *) echo "usage: $0 build|clippy" >&2; exit 2 ;;
esac

run_check() {
    cargo "${args[@]}" || return $?
    if [[ $check == build ]]; then bash scripts/check-molecule-inputs.sh; fi
}
check=$1

local_build() {
    echo "Cargo using job storage ($1)"
    run_check
    exit 0
}

# A different runner, an older CI image, or a busy slot still runs the check.
[[ ${DAIMYO_LOCAL_CACHE:-1} == 1 && ${TMPDIR:-} == /* && -d $TMPDIR &&
   ${CI_PROJECT_ID:-} =~ ^[0-9]+$ && ${CI_COMMIT_REF_PROTECTED:-} =~ ^(true|false)$ ]] ||
    local_build "node cache disabled"
if ! command -v rsync >/dev/null || ! command -v flock >/dev/null; then
    local_build "missing tools"
fi

# One slot per project, protection level and job on each node. The runner
# reclaims top-level TMPDIR entries after 24 hours of inactivity. Refresh
# the directory before use and keep the lock until Cargo exits.
slot="$TMPDIR/daimyo-$CI_PROJECT_ID-$CI_COMMIT_REF_PROTECTED-$1"
umask 077
if [[ -L $slot ]] || ! mkdir -p "$slot" || ! touch "$slot"; then
    local_build "slot unavailable"
fi
exec 9<"$slot"
flock -n 9 || local_build "busy"
clear_slot() {
    rm -rf -- "${slot:?}/target" "${slot:?}/source" "${slot:?}/home"
}
# Leave room for other projects on the smallest (64 GiB) cache disk.
space_ok() {
    df -Pk "$slot" | awk 'NR==2 { ok=($4 >= 16*1024*1024) } END {exit !ok}'
}
if ! space_ok; then
    clear_slot
    local_build "disk pressure"
fi

# Cargo tracks Rust module changes itself. Reset on external compile-time
# inputs (including added/deleted SQL migrations), toolchain or flag changes.
key=$(
    {
        rustc -vV
        echo "${RUSTFLAGS:-}"
        git ls-files -s -- .cargo .sqlx crates/daimyo-store/migrations scripts/prepare-molecule.sh harness/molecule/patches
    } | git hash-object --stdin
)
if [[ $(cat "$slot/key" 2>/dev/null || :) == "$key" ]]; then
    if (( $(du -sk "$slot" | cut -f1) > 8*1024*1024 )); then
        rm -rf -- "${slot:?}/target/debug/incremental"
        if (( $(du -sk "$slot" | cut -f1) > 8*1024*1024 )); then clear_slot; fi
    fi
else
    clear_slot
    echo "$key" >"$slot/key"
fi

# Retain incremental state only for the slow engine/API rebuild. An isolated
# fallback cannot reuse it, so leave that build on the workspace profile.
if [[ $check == build ]]; then
    args+=(--config profile.dev.package.daimyo-engine.incremental=true
           --config profile.dev.package.daimyo-api.incremental=true)
fi

# Check content even for equal-size edits and branch reversions. Deliberately
# omit --times so changed files get fresh mtimes and unchanged files keep theirs.
rsync -rlpc --delete --delete-excluded \
    --exclude=.git --include=/Cargo.toml --include=/Cargo.lock \
    --include=/rust-toolchain.toml --include=/.gitlab-ci.yml \
    --include=/.cargo/ --include=/.sqlx/ --include=/.daimyo-sources/ \
    --include=/src/ --include=/bins/ --include=/crates/ --include=/deploy/ --include=/scripts/ \
    --exclude="/*" ./ "$slot/source/"
export CARGO_HOME="$slot/home" CARGO_TARGET_DIR="$slot/target"
cd "$slot/source"
echo "Cargo using node-local $1 cache"
run_check
