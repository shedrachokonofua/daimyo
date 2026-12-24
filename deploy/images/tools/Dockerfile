# The `tools` sandbox image: the toolchains agents build with, and no agent
# harness. Agents on Molecule run in the runner and use a sandbox only for its
# commands, so nothing of a harness belongs here. It replaces
# harness/omp-dev as the base of Cicada's sandbox classes.
#
#   docker build -t daimyo/sandbox-tools:dev deploy/images/tools
#
# The base is the one the released harness/omp-dev has, so a class that
# moves here keeps its Debian release, its bun and
# /usr/local/bun-node-fallback-bin.
FROM docker.io/library/node:24-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202 AS node
FROM docker.io/oven/bun:1.4.5-slim@sha256:b780593f3e10918cbdaec3d5a08d52224b9198069a65eb47812085c2ec007643 AS runtime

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
COPY smoke.sh /tmp/smoke.sh
RUN HOME=/tmp/home CARGO_HOME=/tmp/cargo bash /tmp/smoke.sh && touch /tmp/verified

FROM runtime
COPY --from=verify /tmp/verified /opt/daimyo-tools-verified
