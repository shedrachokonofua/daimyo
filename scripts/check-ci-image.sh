#!/usr/bin/env bash
# Match the path/NUL/digest/NUL content key in so/ci-templates/ci-image@1.
set -euo pipefail
key=$(
    find deploy/ci -type f ! -path deploy/ci/image-lock | LC_ALL=C sort -u |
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
