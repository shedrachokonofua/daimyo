# Coding toolchains layered on the omp image from this pipeline.
# buildah bud --build-arg OMP_IMAGE=<registry>/daimyo-harness-omp:<sha> \
#   -f harness/omp-dev/Dockerfile .
ARG OMP_IMAGE
FROM docker.io/library/node:24-bookworm-slim AS node
FROM ${OMP_IMAGE}

USER root
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
    && apt-get update \
    && apt-get install -y --no-install-recommends python3 build-essential pkg-config libssl-dev

# Tasks cannot install a toolchain: the root filesystem is read-only. rustup
# matches a repository's `channel` by its exact text, so every channel pinned in
# a rust-toolchain.toml that agents build must be listed here first.
ENV RUSTUP_HOME=/opt/rustup \
    CARGO_HOME=/opt/cargo \
    PATH=/opt/cargo/bin:$PATH
RUN curl --proto '=https' --tlsv1.2 -fsSLo /tmp/rustup-init.sh https://sh.rustup.rs \
    && sh /tmp/rustup-init.sh -y --no-modify-path --profile minimal --default-toolchain stable \
    && rustup component add rustfmt clippy --toolchain stable \
    && rustup toolchain install 1.97 1.99.0 1.100.1 --profile minimal --component rustfmt --component clippy \
    && chmod -R a+rX /opt/rustup /opt/cargo \
    && rm /tmp/rustup-init.sh

# Toolchains are shared read-only; per-task registry/cache writes go to the workspace.
ENV CARGO_HOME=/workspace/.cargo
USER 65534:65534
RUN node --version && NODE_DISABLE_COMPILE_CACHE=1 npm --version && python3 --version \
    && cargo --version && rustfmt --version && cargo clippy --version \
    && for v in 1.97 1.99.0 1.100.1; do \
         cargo +$v --version && cargo +$v fmt --version && cargo +$v clippy --version || exit 1; \
       done
