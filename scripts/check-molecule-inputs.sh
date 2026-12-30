#!/usr/bin/env bash
# If a new local crate joins the runner's dependency graph, edits to its
# source must still rebuild the image after the Cargo.lock change lands.
set -euo pipefail
cd -P "$(dirname "$0")/.."

# The image rules cover direct package inputs, source trees and migrations.
# Require a decision when a new kind of nested input is introduced.
for directory in crates/*/*/ bins/*/*/; do
    case "$directory" in
        */src/|crates/*/migrations/|*/tests/|*/benches/|*/examples/|*/proptest-regressions/) ;;
        *) echo "Classify $directory in .gitlab/ci/images.yml and $0" >&2; exit 1 ;;
    esac
done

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
            for dir in "$path/src" "$path/migrations"; do
                [[ -d $dir ]] || continue
                if ! grep -Fqx "$dir/**/*" <<<"$inputs"; then
                    echo "Missing build:daimyo-molecule input: $dir/**/*" >&2
                    exit 1
                fi
            done
            seen=true ;;
    esac
done <<<"$graph"
if [ "$seen" != true ]; then
    echo "No local packages found in the Molecule graph" >&2
    exit 1
fi

# A production include_str!, include_bytes! or #[path] can reference test
# data outside src/. Check what rustc actually read while building the
# shipped binaries before allowing such a directory to skip image builds.
for binary in daimyo-server daimyoctl daimyo-sidecar daimyo-exec daimyo-molecule; do
    depfile=${CARGO_TARGET_DIR:-target}/debug/$binary.d
    if [[ ! -s $depfile ]]; then
        echo "No compiler input list for $binary at $depfile" >&2
        exit 1
    fi
    if grep -Eq '/(bins|crates)/[^/ ]+/(tests|benches|examples|proptest-regressions)/' "$depfile"; then
        echo "$binary reads a test-only path. Include it in the image rules before merging." >&2
        exit 1
    fi
done
