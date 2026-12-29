# The `tools` sandbox image: the toolchains agents build with, and no agent
# harness. Agents on Molecule run in the runner and use a sandbox only for its
# commands, so nothing of a harness belongs here. It replaces
# harness/omp-dev as the base of Cicada's sandbox classes.
#
# Build from the repository root:
#   buildah bud -f deploy/images/tools/Dockerfile .
#
# Uses debian:bookworm-slim (matching deploy/images/shell and
# node:24-bookworm-slim) and installs SHA-256-verified Bun 1.3.14 (matching
# deploy/ci/Dockerfile) behind scripts/bun-version-guard.sh so repo-pinned Bun
# versions match CI or fail loudly instead of silently passing on drift.
FROM docker.io/library/node:24-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202 AS node
FROM docker.io/library/debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime

COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential ca-certificates curl git jq libssl-dev patch pkg-config procps python3 ripgrep

# Repo toolchain Bun: keep BUN_VERSION aligned with deploy/ci/Dockerfile and
# guard repo pins via scripts/bun-version-guard.sh so a mismatched
# packageManager / .bun-version fails fast instead of silently drifting.
ARG BUN_VERSION=1.3.14
ARG BUN_SHA256=951ee2aee855f08595aeec6225226a298d3fea83a3dcd6465c09cbccdf7e848f
ARG TARGETARCH=amd64
RUN set -eux; \
    test "${TARGETARCH}" = "amd64"; \
    mkdir -p "/opt/bun/${BUN_VERSION}/bin"; \
    curl -fsSL -o /tmp/bun.zip \
        "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-x64.zip"; \
    echo "${BUN_SHA256}  /tmp/bun.zip" | sha256sum -c -; \
    python3 -c 'import sys, zipfile; z=zipfile.ZipFile("/tmp/bun.zip"); open(sys.argv[1],"wb").write(z.read("bun-linux-x64/bun"))' "/opt/bun/${BUN_VERSION}/bin/bun"; \
    chmod 0755 "/opt/bun/${BUN_VERSION}/bin/bun"; \
    ln -sf bun "/opt/bun/${BUN_VERSION}/bin/bunx"; \
    printf '%s\n' "${BUN_VERSION}" > /opt/bun/default-version; \
    rm -f /tmp/bun.zip; \
    chmod -R a+rX /opt/bun; \
    "/opt/bun/${BUN_VERSION}/bin/bun" --version | grep -Fx "${BUN_VERSION}"
COPY scripts/bun-version-guard.sh /usr/local/bin/bun
RUN set -eux; \
    chmod 0755 /usr/local/bin/bun; \
    printf '#!/bin/sh\nexec /usr/local/bin/bun x "$@"\n' > /usr/local/bin/bunx; \
    chmod 0755 /usr/local/bin/bunx

# A sandbox cannot install a toolchain: the root filesystem is read-only.
# rustup matches a repository's `channel` by its exact text, so every channel
# pinned in a rust-toolchain.toml that agents build must be listed here first.
# Until harness/omp-dev is gone, keep the list equal to the one there.
ENV RUSTUP_HOME=/opt/rustup \
    CARGO_HOME=/opt/cargo \
    PATH=/opt/cargo/bin:$PATH
RUN curl --proto '=https' --tlsv1.2 -fsSLo /tmp/rustup-init.sh https://sh.rustup.rs \
    && sh /tmp/rustup-init.sh -y --no-modify-path --profile minimal --default-toolchain stable \
    && rustup component add rustfmt clippy --toolchain stable \
    && rustup toolchain install 1.97 1.99.0 1.100.1 --profile minimal --component rustfmt --component clippy \
    && chmod -R a+rX /opt/rustup /opt/cargo \
    && rm /tmp/rustup-init.sh \
    && useradd --system --uid 10001 --home-dir /workspace --shell /bin/bash sandbox \
    && mkdir -p /workspace && chown 10001:10001 /workspace

# Toolchains are shared read-only; caches and the home go to the workspace.
# The sandbox service sets HOME to the same path.
ENV CARGO_HOME=/workspace/.cargo \
    HOME=/workspace/home \
    BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
WORKDIR /workspace
USER 10001:10001
CMD ["sleep", "infinity"]

# Every tool is used once, as the uid a sandbox runs as. Each Rust version is
# picked the way a repository picks it, by the text of its rust-toolchain.toml.
# The image is not published when any of this fails.
FROM runtime AS verify
COPY deploy/images/tools/smoke.sh /tmp/smoke.sh
RUN HOME=/tmp/home CARGO_HOME=/tmp/cargo bash /tmp/smoke.sh && touch /tmp/verified

FROM runtime
COPY --from=verify /tmp/verified /opt/daimyo-tools-verified
