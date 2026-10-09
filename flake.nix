{
  description = "Daimyo development shell";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          # Rust itself comes from rustup (rust-toolchain.toml); this shell supplies
          # the native toolchain, services, and tools the workspace needs.
          packages = with pkgs; [
            stdenv.cc
            pkg-config
            cmake
            perl
            openssl
            protobuf
            postgresql_17
            nats-server
            seaweedfs
            sqlx-cli
            go-task
            kubernetes-helm
            kubectl
            kind
            uv
            bun
            git
          ];
          shellHook = ''
            eval "$(scripts/dev-native.sh env)"
          '';
        };
      });
    };
}
