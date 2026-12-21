# daimyo-nix: lightweight static-Nix init image (~17 MB compressed).
#
# Injected by daimyo-launcher as the `install-nix` initContainer on every Kata
# task and session pod when `config.nix.image` is set. Copies a statically
# linked musl `nix` binary + symlinks + CA bundle into `/opt/daimyo/nix` and
# initializes `/nix` outside `/workspace` so Nix works inside any container
# image (Debian, Alpine, omp, claude-code, strands) without polluting session
# journals.
#
# Build from deploy/images/nix:
#   buildah bud --platform linux/amd64 -f deploy/images/nix/Dockerfile deploy/images/nix

FROM docker.io/library/alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS fetch

# Official Hydra `buildStatic.nix-cli.x86_64-linux` (Nix 2.34.10, static musl)
# published on cache.nixos.org and verified by SHA-256 below.
ARG NIX_VERSION=2.34.10
ARG NIX_NAR_URL=https://cache.nixos.org/nar/0k2md8naqk1ws7fsl3s1gy2xds77y59aazp0bv27xxrxiyrs57qr.nar.zst
ARG NIX_NAR_SHA256=db59b1304710acee8afdae57580920cf8eb70a4033d214cd397cb18d7730f1bb

RUN --mount=type=cache,target=/var/cache/apk \
    apk add --cache-dir=/var/cache/apk ca-certificates curl python3 zstd

COPY extract-nar.py /tmp/extract-nar.py

RUN set -eux; \
    curl -fsSLo /tmp/nix.nar.zst "${NIX_NAR_URL}"; \
    echo "${NIX_NAR_SHA256}  /tmp/nix.nar.zst" | sha256sum -c -; \
    mkdir -p /dist/etc/ssl/certs; \
    zstd -dc /tmp/nix.nar.zst | python3 /tmp/extract-nar.py /dist; \
    cp /etc/ssl/certs/ca-certificates.crt /dist/etc/ssl/certs/ca-certificates.crt; \
    test -x /dist/bin/nix; \
    test -L /dist/bin/nix-shell; \
    test -L /dist/bin/nix-build; \
    test -L /dist/bin/nix-store; \
    python3 -c 'import struct; f=open("/dist/bin/nix","rb"); b=f.read(64); assert b[:4]==b"\x7fELF" and b[4]==2; e_phoff,=struct.unpack_from("<Q",b,32); e_phentsize,e_phnum=struct.unpack_from("<HH",b,54); f.seek(e_phoff); phs=[struct.unpack("<I",f.read(e_phentsize)[:4])[0] for _ in range(e_phnum)]; assert 2 not in phs and 3 not in phs, f"not static ELF: {phs}"'; \
    /dist/bin/nix --version | grep -Fq "${NIX_VERSION}"; \
    rm -f /tmp/nix.nar.zst /tmp/extract-nar.py

FROM docker.io/library/busybox:1.38-musl@sha256:d08c8fa1bd2ff48a2e28bab531d5076edf66eed42730a526557206210ebe529c AS runtime

COPY --from=fetch /dist /dist
COPY install-nix.sh /install-nix

RUN chmod 0755 /install-nix && chmod -R a+rX /dist

USER 65534:65534
ENTRYPOINT ["/install-nix"]

FROM runtime AS verify

RUN set -eux; \
    test "$(id -u)" = 65534; \
    NIX_OPT_DIR=/tmp/verify-opt NIX_STORE_DIR=/tmp/verify-nix /install-nix; \
    /tmp/verify-opt/bin/nix --version > /tmp/nix-verified; \
    test -L /tmp/verify-opt/bin/nix-shell; \
    test -f /tmp/verify-opt/etc/ssl/certs/ca-certificates.crt; \
    test -d /tmp/verify-nix/store; \
    test -d /tmp/verify-nix/var/nix/db; \
    rm -rf /tmp/verify-opt /tmp/verify-nix

FROM runtime
COPY --from=verify /tmp/nix-verified /dist/verified
