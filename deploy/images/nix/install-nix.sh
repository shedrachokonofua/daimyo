#!/bin/sh
# Init-container entrypoint for daimyo-nix: copies the static nix binary,
# its standard nix-* symlinks and CA certificate bundle into the shared
# /opt/daimyo/nix emptyDir, and initializes the writable single-user /nix
# store hierarchy under the pod's uid/gid (65534:65534).
set -eu

opt_dir="${NIX_OPT_DIR:-/opt/daimyo/nix}"
store_dir="${NIX_STORE_DIR:-/nix}"

mkdir -p \
  "$opt_dir/bin" \
  "$opt_dir/etc/ssl/certs" \
  "$store_dir/store" \
  "$store_dir/var/nix/db" \
  "$store_dir/var/nix/gcroots" \
  "$store_dir/var/nix/profiles" \
  "$store_dir/var/nix/temproots" \
  "$store_dir/var/log/nix"

cp -a /dist/bin/. "$opt_dir/bin/"
cp /dist/etc/ssl/certs/ca-certificates.crt "$opt_dir/etc/ssl/certs/ca-certificates.crt"
