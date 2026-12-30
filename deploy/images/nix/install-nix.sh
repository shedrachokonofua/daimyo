#!/bin/sh
# Init-container entrypoint for daimyo-nix: copies the static nix binary,
# its standard nix-* symlinks and CA certificate bundle into the shared
# /opt/daimyo/nix emptyDir, and initializes the writable single-user /nix
# store hierarchy under the pod's own uid (e.g. 10001 for sandboxes, 65534
# for task pods).
#
# Kubelet applies fsGroup by setting the setgid bit (e.g. 2777/2755) on the
# root-owned /nix emptyDir mount. We never chmod $store_dir itself and never
# drop fsGroup; instead we explicitly clear g-s on the directories we create
# and own (parents first, including the Nix 2.30+ default build-dir
# $store_dir/var/nix/builds at 0700) and verify both parent and fresh child
# ownership/mode have no special bits before exiting 0.
set -eu

dist_dir="${NIX_DIST_DIR:-/dist}"
opt_dir="${NIX_OPT_DIR:-/opt/daimyo/nix}"
store_dir="${NIX_STORE_DIR:-/nix}"
expected_uid="$(id -u)"
probe_dir=""

cleanup() {
  if [ -n "$probe_dir" ]; then
    rm -rf "$probe_dir"
    probe_dir=""
  fi
}
trap cleanup EXIT INT TERM HUP

# Prints "<uid> <octal-mode>" including setuid/setgid/sticky bits.
# The runtime image is busybox:1.38-musl, whose stat supports -c '%u %a'.
stat_uid_mode() {
  stat -c '%u %a' "$1"
}

normalize_mode() {
  mode="$1"
  case "$mode" in
    0[0-7][0-7][0-7]) printf '%s\n' "${mode#0}" ;;
    *) printf '%s\n' "$mode" ;;
  esac
}

assert_owned_dir_mode() {
  path="$1"
  want_mode="$2"
  if [ -L "$path" ] || [ ! -d "$path" ]; then
    echo "install-nix: expected non-symlink directory at $path" >&2
    exit 1
  fi
  meta="$(stat_uid_mode "$path")"
  got_uid="${meta%% *}"
  got_mode="$(normalize_mode "${meta#* }")"
  if [ "$got_uid" != "$expected_uid" ] || [ "$got_mode" != "$want_mode" ]; then
    echo "install-nix: $path has uid=$got_uid mode=$got_mode, expected uid=$expected_uid mode=$want_mode" >&2
    exit 1
  fi
}

# Create and normalize an owned directory under $store_dir. Clearing g-s
# explicitly is required because numeric 4-digit chmod (e.g. 0755) preserves
# S_ISGID on directories in POSIX/GNU coreutils.
prepare_dir() {
  path="$1"
  mode="$2"
  mkdir -p "$path"
  if [ -L "$path" ] || [ ! -d "$path" ]; then
    echo "install-nix: refusing to chmod non-directory or symlink $path" >&2
    exit 1
  fi
  chmod g-s "$path"
  chmod "0$mode" "$path"
  assert_owned_dir_mode "$path" "$mode"
}

# Verify a freshly created child directory is owned by the current uid and
# inherits no setuid/setgid/sticky bits.
verify_fresh_child() {
  parent="$1"
  probe_dir="$(mktemp -d "$parent/.daimyo-probe.XXXXXX")"
  if [ -L "$probe_dir" ] || [ ! -d "$probe_dir" ]; then
    echo "install-nix: failed to create probe directory in $parent" >&2
    exit 1
  fi
  meta="$(stat_uid_mode "$probe_dir")"
  got_uid="${meta%% *}"
  got_mode="$(normalize_mode "${meta#* }")"
  cleanup
  if [ "$got_uid" != "$expected_uid" ]; then
    echo "install-nix: fresh child in $parent has uid=$got_uid, expected uid=$expected_uid" >&2
    exit 1
  fi
  case "$got_mode" in
    [0-7][0-7][0-7]) ;;
    *)
      echo "install-nix: fresh child in $parent inherited special mode bits: mode=$got_mode" >&2
      exit 1
      ;;
  esac
}

mkdir -p \
  "$opt_dir/bin" \
  "$opt_dir/etc/ssl/certs"

# Order matters: clear g-s on each parent before creating deeper descendants.
prepare_dir "$store_dir/store" 755
prepare_dir "$store_dir/var" 755
prepare_dir "$store_dir/var/nix" 755
prepare_dir "$store_dir/var/nix/db" 755
prepare_dir "$store_dir/var/nix/gcroots" 755
prepare_dir "$store_dir/var/nix/profiles" 755
prepare_dir "$store_dir/var/nix/temproots" 755
prepare_dir "$store_dir/var/nix/builds" 700
prepare_dir "$store_dir/var/log" 755
prepare_dir "$store_dir/var/log/nix" 755

# Verify fresh children in both the store root and the Nix 2.34 default
# build-dir lose setgid and match our uid.
verify_fresh_child "$store_dir/store"
verify_fresh_child "$store_dir/var/nix/builds"

cp -a "$dist_dir/bin/." "$opt_dir/bin/"
cp "$dist_dir/etc/ssl/certs/ca-certificates.crt" "$opt_dir/etc/ssl/certs/ca-certificates.crt"
