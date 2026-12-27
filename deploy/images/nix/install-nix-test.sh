#!/bin/sh
# Test deploy/images/nix/install-nix.sh against a simulated setgid (2777) /nix
# emptyDir mount without requiring root or a container runtime.
#
# On Linux, mkdir(2) natively inherits S_ISGID from setgid parent directories.
# On platforms whose filesystem does not (e.g. macOS APFS), this test injects
# a PATH wrapper for mkdir that replicates Linux S_ISGID inheritance so the
# real install-nix.sh script is exercised against inherited setgid bits.
set -eu

script_dir="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
install_nix="$script_dir/install-nix.sh"

# Require GNU/BusyBox-compatible `stat -c '%u %a'` (the image runs busybox:1.38-musl).
if ! stat -c '%u %a' "$install_nix" >/dev/null 2>&1; then
  echo "install-nix-test: requires GNU/BusyBox stat supporting -c '%u %a' on PATH" >&2
  exit 1
fi

tmp="$(mktemp -d)"
cleanup() {
  chmod -R u+w "$tmp" 2>/dev/null || true
  rm -rf "$tmp"
}
trap cleanup EXIT

uid="$(id -u)"
real_mkdir="$(command -v mkdir)"
real_stat="$(command -v stat)"
real_mktemp="$(command -v mktemp)"

# Create fake /dist layout matching the daimyo-nix image.
dist="$tmp/dist"
mkdir -p "$dist/bin" "$dist/etc/ssl/certs"
printf '#!/bin/sh\necho nix-stub\n' > "$dist/bin/nix"
chmod 0755 "$dist/bin/nix"
ln -s nix "$dist/bin/nix-shell"
printf 'fake-ca\n' > "$dist/etc/ssl/certs/ca-certificates.crt"

# Build a shim dir replicating Linux mkdir(2)/mktemp(1) setgid inheritance on
# filesystems (like APFS) that do not inherit S_ISGID automatically.
shims="$tmp/shims"
mkdir -p "$shims"
real_chmod="$(command -v chmod)"

# Mark every directory in the created chain whose existing parent has setgid.
cat > "$shims/mkdir" <<EOF
#!/bin/sh
set -eu
inherit=""
for arg in "\$@"; do
  case "\$arg" in
    -*) continue ;;
  esac
  # Remember the highest missing component whose existing parent is setgid.
  cur="\$arg"
  chain=""
  while [ ! -e "\$cur" ] && [ "\$cur" != "/" ] && [ "\$cur" != "." ]; do
    chain="\$cur:\$chain"
    parent="\$(dirname "\$cur")"
    [ "\$parent" = "\$cur" ] && break
    cur="\$parent"
  done
  if [ -d "\$cur" ]; then
    pmode=\$("$real_stat" -c '%a' "\$cur")
    case "\$pmode" in
      [2367]???) inherit="\$inherit \$chain" ;;
    esac
  fi
done
"$real_mkdir" "\$@"
old_ifs="\$IFS"
for chain in \$inherit; do
  IFS=:
  for d in \$chain; do
    IFS="\$old_ifs"
    [ -n "\$d" ] && [ -d "\$d" ] && "$real_chmod" g+s "\$d"
  done
  IFS="\$old_ifs"
done
EOF
chmod 0755 "$shims/mkdir"

cat > "$shims/mktemp" <<EOF
#!/bin/sh
set -eu
out=\$("$real_mktemp" "\$@")
if [ -d "\$out" ]; then
  parent="\$(dirname "\$out")"
  pmode=\$("$real_stat" -c '%a' "\$parent")
  case "\$pmode" in
    [2367]???) "$real_chmod" g+s "\$out" ;;
  esac
fi
printf '%s\n' "\$out"
EOF
chmod 0755 "$shims/mktemp"

assert_mode() {
  path="$1"
  want="$2"
  got="$("$real_stat" -c '%u %a' "$path")"
  if [ "$got" != "$uid $want" ]; then
    echo "FAIL: $path got '$got', expected '$uid $want'" >&2
    exit 1
  fi
}

assert_no_setgid() {
  path="$1"
  got="$("$real_stat" -c '%a' "$path")"
  case "$got" in
    [0-7][0-7][0-7]) ;;
    *)
      echo "FAIL: $path kept special bits: mode=$got" >&2
      exit 1
      ;;
  esac
}

# --- Case 1: Fresh setgid (2777) /nix mount + umask 0002 ---
case1="$tmp/case1"
mkdir -p "$case1/nix" "$case1/opt"
chmod 2777 "$case1/nix"

# Sanity check: under our test environment, a direct child of 2777 inherits setgid.
PATH="$shims:$PATH" mkdir -p "$case1/nix/probe-sgid/nested"
case "$("$real_stat" -c '%a' "$case1/nix/probe-sgid/nested")" in
  [2367]???) ;;
  *)
    echo "FAIL: test precondition broken (mkdir did not inherit setgid)" >&2
    exit 1
    ;;
esac
rm -rf "$case1/nix/probe-sgid"

(
  umask 0002
  PATH="$shims:$PATH" \
    NIX_DIST_DIR="$dist" \
    NIX_OPT_DIR="$case1/opt" \
    NIX_STORE_DIR="$case1/nix" \
    sh "$install_nix"
)

# Mount root must NOT have been chmodded.
assert_mode "$case1/nix" 2777

for d in \
  store \
  var \
  var/nix \
  var/nix/db \
  var/nix/gcroots \
  var/nix/profiles \
  var/nix/temproots \
  var/log \
  var/log/nix
do
  assert_mode "$case1/nix/$d" 755
done
assert_mode "$case1/nix/var/nix/builds" 700

assert_no_probe() {
  root="$1"
  for entry in "$root"/.daimyo-probe.*; do
    if [ -e "$entry" ] || [ -L "$entry" ]; then
      echo "FAIL: leftover probe entry $entry" >&2
      exit 1
    fi
  done
}

# No leftover probe directories.
for root in "$case1/nix/store" "$case1/nix/var/nix/builds"; do
  assert_no_probe "$root"
done

# Fresh child directories under store and builds must NOT inherit setgid.
PATH="$shims:$PATH" mkdir "$case1/nix/store/fresh-child"
PATH="$shims:$PATH" mkdir "$case1/nix/var/nix/builds/fresh-build"
assert_no_setgid "$case1/nix/store/fresh-child"
assert_no_setgid "$case1/nix/var/nix/builds/fresh-build"

# Simulate nixpkgs unpackPhase: cp -r of a 0555 store source tree into builds.
src="$case1/nix/store/00000000000000000000000000000000-source"
mkdir -p "$src/sub"
printf 'module example.com/yuba\n' > "$src/go.mod"
printf 'package main\n' > "$src/sub/main.go"
chmod 0444 "$src/go.mod" "$src/sub/main.go"
chmod 0555 "$src/sub" "$src"

build_top="$case1/nix/var/nix/builds/nix-build-1"
mkdir "$build_top"
cp -r "$src" "$build_top/source"
assert_no_setgid "$build_top/source"
assert_no_setgid "$build_top/source/sub"
cp -pr "$src" "$build_top/source-pr"
assert_no_setgid "$build_top/source-pr"
assert_no_setgid "$build_top/source-pr/sub"
chmod -R u+w "$build_top" "$src"

# Copied /opt/daimyo/nix artifacts are intact.
test -x "$case1/opt/bin/nix"
test -L "$case1/opt/bin/nix-shell"
test -f "$case1/opt/etc/ssl/certs/ca-certificates.crt"

# --- Case 2: Existing dirty setgid (2755) descendants (idempotent repair) ---
case2="$tmp/case2"
mkdir -p "$case2/nix/store" "$case2/nix/var/nix/builds" "$case2/nix/var/log/nix" "$case2/opt"
chmod 2777 "$case2/nix"
chmod 2755 "$case2/nix/store" "$case2/nix/var" "$case2/nix/var/nix" "$case2/nix/var/nix/builds" "$case2/nix/var/log" "$case2/nix/var/log/nix"

PATH="$shims:$PATH" \
  NIX_DIST_DIR="$dist" \
  NIX_OPT_DIR="$case2/opt" \
  NIX_STORE_DIR="$case2/nix" \
  sh "$install_nix"

assert_mode "$case2/nix" 2777
assert_mode "$case2/nix/store" 755
assert_mode "$case2/nix/var" 755
assert_mode "$case2/nix/var/nix" 755
assert_mode "$case2/nix/var/nix/builds" 700
assert_mode "$case2/nix/var/log" 755
assert_mode "$case2/nix/var/log/nix" 755

# --- Case 3: Non-existent store_dir (mirrors Dockerfile verify stage) ---
case3="$tmp/case3"
mkdir -p "$case3/opt"
NIX_DIST_DIR="$dist" \
  NIX_OPT_DIR="$case3/opt" \
  NIX_STORE_DIR="$case3/new/nix" \
  sh "$install_nix"
assert_mode "$case3/new/nix/store" 755
assert_mode "$case3/new/nix/var/nix/builds" 700

# --- Case 4: Refuses symlink at builds ---
case4="$tmp/case4"
mkdir -p "$case4/nix/var/nix" "$case4/opt" "$case4/elsewhere"
ln -s "$case4/elsewhere" "$case4/nix/var/nix/builds"
if NIX_DIST_DIR="$dist" \
  NIX_OPT_DIR="$case4/opt" \
  NIX_STORE_DIR="$case4/nix" \
  sh "$install_nix" 2>"$case4/err"; then
  echo "FAIL: install-nix.sh accepted symlink at builds" >&2
  exit 1
fi
grep -Fq "symlink" "$case4/err"

# --- Case 5: Fails loudly if a fresh child inherits setgid (2700) and cleans probe ---
case5="$tmp/case5"
mkdir -p "$case5/nix" "$case5/opt" "$case5/bad-stat"
cat > "$case5/bad-stat/stat" <<EOF
#!/bin/sh
if [ "\$1" = "-c" ]; then
  case "\$3" in
    *.daimyo-probe.*) printf '%s 2700\n' "$uid"; exit 0 ;;
  esac
fi
exec "$real_stat" "\$@"
EOF
chmod 0755 "$case5/bad-stat/stat"
if PATH="$case5/bad-stat:$PATH" \
  NIX_DIST_DIR="$dist" \
  NIX_OPT_DIR="$case5/opt" \
  NIX_STORE_DIR="$case5/nix" \
  sh "$install_nix" 2>"$case5/err"; then
  echo "FAIL: install-nix.sh accepted setgid fresh child" >&2
  exit 1
fi
grep -Fq "special mode bits" "$case5/err"
assert_no_probe "$case5/nix/store"

# --- Case 6: Fails loudly on unexpected owner uid ---
case6="$tmp/case6"
mkdir -p "$case6/nix" "$case6/opt" "$case6/wrong-uid"
cat > "$case6/wrong-uid/stat" <<EOF
#!/bin/sh
if [ "\$1" = "-c" ]; then
  case "\$3" in
    */var/nix/builds) printf '99999 700\n'; exit 0 ;;
  esac
fi
exec "$real_stat" "\$@"
EOF
chmod 0755 "$case6/wrong-uid/stat"
if PATH="$case6/wrong-uid:$PATH" \
  NIX_DIST_DIR="$dist" \
  NIX_OPT_DIR="$case6/opt" \
  NIX_STORE_DIR="$case6/nix" \
  sh "$install_nix" 2>"$case6/err"; then
  echo "FAIL: install-nix.sh accepted wrong owner uid" >&2
  exit 1
fi
grep -Fq "expected uid=$uid" "$case6/err"

echo "PASS: install-nix-test.sh (all 6 cases)"
