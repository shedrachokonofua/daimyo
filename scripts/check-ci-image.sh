#!/usr/bin/env bash
# Match the input_paths and path/NUL/digest/NUL hash used by the CI image.
set -euo pipefail
key=$(
    find deploy/ci rust-toolchain.toml -type f ! -path deploy/ci/image-lock | LC_ALL=C sort -u |
        while IFS= read -r file; do
            printf '%s\0' "$file"
            sha256sum "$file" | awk '{printf "%s", $1}'
            printf '\0'
        done | sha256sum | cut -c1-16
)
if [[ $key != "${DAIMYO_CI_INPUTS:-}" ]]; then
    echo "Set DAIMYO_CI_INPUTS to $key in .gitlab-ci.yml" >&2
    exit 1
fi
