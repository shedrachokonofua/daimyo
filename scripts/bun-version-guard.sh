#!/bin/sh
# Resolve `bun` from the repository's pinned version instead of letting a
# harness runtime leak onto $PATH.
#
# Installed Bun binaries live under ${DAIMYO_BUN_ROOT:-/opt/bun}/<version>/bin/bun.
# The fallback default version comes from ${DAIMYO_BUN_DEFAULT} or
# ${DAIMYO_BUN_ROOT:-/opt/bun}/default-version.
#
# When a repo declares `"packageManager": "bun@<ver>"` in `package.json` or a
# `.bun-version` file (walking upward from `--cwd`/`-C` or `$PWD` up to the
# enclosing `.git` boundary), this shim runs that exact installed version or
# fails fast instead of silently executing under a mismatched Bun.
set -eu

bun_root="${DAIMYO_BUN_ROOT:-/opt/bun}"

default_version="${DAIMYO_BUN_DEFAULT:-}"
if [ -z "$default_version" ] && [ -r "${bun_root}/default-version" ]; then
    IFS= read -r default_version < "${bun_root}/default-version" || true
fi

# Normalize whitespace, optional leading "bun-v"/"v", and "+metadata" suffix.
normalize_version() {
    raw="$1"
    # Strip CR/LF and outer spaces/tabs.
    raw="$(printf '%s' "$raw" | tr -d '\r\n' | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
    raw="${raw%%+*}"
    case "$raw" in
        bun-v*) raw="${raw#bun-v}" ;;
        v*) raw="${raw#v}" ;;
    esac
    printf '%s' "$raw"
}

is_valid_version() {
    case "$1" in
        ""|*/*|*..*) return 1 ;;
        [0-9]*)
            case "$1" in
                *[!0-9A-Za-z._-]*) return 1 ;;
                *) return 0 ;;
            esac
            ;;
        *) return 1 ;;
    esac
}

list_installed() {
    found=""
    if [ -d "$bun_root" ]; then
        for cand in "$bun_root"/*/bin/bun; do
            [ -x "$cand" ] || continue
            ver="${cand#"${bun_root}/"}"
            ver="${ver%/bin/bun}"
            if [ -z "$found" ]; then
                found="$ver"
            else
                found="${found}, ${ver}"
            fi
        done
    fi
    if [ -z "$found" ]; then
        printf 'none'
    else
        printf '%s' "$found"
    fi
}

# Detect an explicit global `--cwd <dir>`, `--cwd=<dir>`, or `-C <dir>` before
# `--` or arbitrary script arguments so `bun run --cwd apps/web test` resolves
# pins from `apps/web` without mistaking a script's own `--cwd` flag.
search_dir="$PWD"
after_subcmd=""
expect_cwd=""
for arg in "$@"; do
    if [ -n "$expect_cwd" ]; then
        if [ -d "$arg" ]; then
            search_dir="$(cd "$arg" 2>/dev/null && pwd || printf '%s' "$search_dir")"
        fi
        expect_cwd=""
        continue
    fi
    case "$arg" in
        --)
            break
            ;;
        --cwd|-C)
            expect_cwd="1"
            ;;
        --cwd=*)
            cwd_val="${arg#--cwd=}"
            if [ -d "$cwd_val" ]; then
                search_dir="$(cd "$cwd_val" 2>/dev/null && pwd || printf '%s' "$search_dir")"
            fi
            ;;
        -*)
            ;;
        *)
            if [ -z "$after_subcmd" ]; then
                case "$arg" in
                    run|test|install|add|remove|build|x)
                        after_subcmd="1"
                        ;;
                    *)
                        break
                        ;;
                esac
            else
                # Once the script/package/file positional starts, stop parsing flags.
                break
            fi
            ;;
    esac
done

required_version=""
required_source=""

cur="$search_dir"
while :; do
    if [ -f "${cur}/.bun-version" ]; then
        IFS= read -r line < "${cur}/.bun-version" || true
        ver="$(normalize_version "$line")"
        if [ -n "$ver" ]; then
            required_version="$ver"
            required_source="${cur}/.bun-version"
            break
        fi
    fi

    if [ -f "${cur}/package.json" ] && grep -q '"packageManager"' "${cur}/package.json" 2>/dev/null; then
        pm=""
        if command -v jq >/dev/null 2>&1; then
            pm="$(jq -r 'if (.packageManager | type) == "string" then .packageManager else "" end' "${cur}/package.json" 2>/dev/null || true)"
        else
            pm="$(sed -n 's/.*"packageManager"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "${cur}/package.json" | head -n 1 || true)"
        fi
        case "$pm" in
            bun@*)
                ver="$(normalize_version "${pm#bun@}")"
                if [ -n "$ver" ]; then
                    required_version="$ver"
                    required_source="${cur}/package.json (packageManager: ${pm})"
                    break
                fi
                ;;
        esac
    fi

    # Stop at the enclosing git worktree/repo root so parent dirs cannot leak pins.
    if [ -e "${cur}/.git" ] || [ "$cur" = "/" ]; then
        break
    fi
    parent="$(dirname "$cur")"
    if [ "$parent" = "$cur" ]; then
        break
    fi
    cur="$parent"
done

if [ -n "$required_version" ]; then
    if ! is_valid_version "$required_version"; then
        printf 'daimyo: invalid pinned bun version %s in %s\n' "$required_version" "$required_source" >&2
        exit 1
    fi
    target="${bun_root}/${required_version}/bin/bun"
    if [ -x "$target" ]; then
        exec "$target" "$@"
    fi
    printf 'daimyo: repo requires bun %s (from %s), but installed sandbox Bun version(s): %s\n' \
        "$required_version" "$required_source" "$(list_installed)" >&2
    printf 'daimyo: refusing to run a mismatched Bun; execute in the repo CI image or install bun %s under %s/%s/bin/bun\n' \
        "$required_version" "$bun_root" "$required_version" >&2
    exit 1
fi

default_version="$(normalize_version "$default_version")"
if ! is_valid_version "$default_version"; then
    printf 'daimyo: no default Bun version configured under %s/default-version (installed: %s)\n' \
        "$bun_root" "$(list_installed)" >&2
    exit 1
fi
target="${bun_root}/${default_version}/bin/bun"
if [ ! -x "$target" ]; then
    printf 'daimyo: default Bun %s is missing at %s (installed: %s)\n' \
        "$default_version" "$target" "$(list_installed)" >&2
    exit 1
fi
exec "$target" "$@"
