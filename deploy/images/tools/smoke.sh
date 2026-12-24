#!/usr/bin/env bash
# Uses each tool of the `tools` sandbox image once; run by its `verify` stage.
set -euxo pipefail
mkdir -p "$HOME"
cd "$(mktemp -d)"

test "$(id -u)" = 10001
test "$(node -p '6 * 7')" = 42
test "$(bun -e 'console.log(6 * 7)')" = 42
test "$(python3 -c 'print(6 * 7)')" = 42
npm --version
npx --version
curl --version
patch --version
ps --version
test "$(echo '{"a": 42}' | jq .a)" = 42
echo needle > hay
rg -q needle hay
git init -q repo
git -C repo status --short

# A C program against libssl: gcc, make's implicit rules, pkg-config, headers.
cat > tls.c <<'C'
#include <openssl/ssl.h>
int main(void) { return SSL_CTX_new(TLS_method()) == 0; }
C
make tls CFLAGS="$(pkg-config --cflags openssl)" LDLIBS="$(pkg-config --libs openssl)"
./tls

mkdir -p crate/src
cd crate
cat > Cargo.toml <<'T'
[package]
name = "smoke"
version = "0.0.0"
edition = "2024"
T
cat > src/main.rs <<'R'
fn main() {
    println!("ok");
}

#[test]
fn passes() {
    assert_eq!(6 * 7, 42);
}
R
for channel in stable 1.97 1.99.0 1.100.1; do
  printf '[toolchain]\nchannel = "%s"\ncomponents = ["rustfmt", "clippy"]\n' "$channel" > rust-toolchain.toml
  rustc --version
  if [ "$channel" != stable ]; then rustc --version | grep -F "rustc $channel"; fi
  cargo fmt -- --check
  cargo clippy --offline -- -D warnings
  cargo test --offline
  test "$(cargo run --offline --quiet)" = ok
done
