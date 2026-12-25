#!/usr/bin/env bash
# If a new local crate joins the runner's dependency graph, edits to its
# source must still rebuild the image after the Cargo.lock change lands.
set -euo pipefail
cd -P "$(dirname "$0")/.."

inputs=$(awk '
    /^  - / || /^[^[:space:]#]/ { job=0 }
    $1 == "name:" { job=($2 == "daimyo-molecule") }
    job && $1 == "-" { print $2 }
' .gitlab/ci/images.yml)
graph=$(cargo tree --color never --locked --target x86_64-unknown-linux-gnu \
    -p daimyo-molecule -e normal,build --prefix none)
seen=false
while IFS= read -r line; do
    case "$line" in
        *"($PWD/bins/"*|*"($PWD/crates/"*)
            path=${line#*"($PWD/"}
            path=${path%%)*}
            if ! grep -Fqx "$path/**/*" <<<"$inputs"; then
                echo "Missing build:daimyo-molecule input: $path/**/*" >&2
                exit 1
            fi
            seen=true ;;
    esac
done <<<"$graph"
if [ "$seen" != true ]; then
    echo "No local packages found in the Molecule graph" >&2
    exit 1
fi
