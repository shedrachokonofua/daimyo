# Daimyo CI base image: the toolchain every check/test job needs.
#
#   rustup              — workspace compiler and components from rust-toolchain.toml
#   postgresql-client   — pg_isready + psql for the roles in deploy/dev/initdb.sql
#   curl                — service readiness waits
#   uv                  — Python SDK sync/test (provisions its own Python 3.12)
#   bun                 — TypeScript SDK test/typecheck (matches the
#                         oven/bun:1.3.14-slim bases of examples/echo-agent-ts)
#   awscli              — S3 bucket setup, exactly like deploy/dev/compose.yaml's
#                         minio-init service (rustfs validates SigV4 strictly;
#                         hand-rolled curl signatures get 400s)
#   nats-server         — tests that start their own NATS server with an accounts
#                         config (daimyo-events accounts_test, the chart test)
#   helm                — the chart render test (daimyo-server config tests)
#   mold                — faster dev and test links on Linux
#
# A change to this directory or rust-toolchain.toml builds a commit image
# before the checks start. Other commits use the same content tag.

FROM docker.io/library/rust:1.99-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        rsync \
        util-linux \
        postgresql-client

COPY --from=docker.io/library/nats:2.15-alpine@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523 /usr/local/bin/nats-server /usr/local/bin/nats-server

ARG HELM_VERSION=3.19.1
RUN curl -fsSL "https://get.helm.sh/helm-v${HELM_VERSION}-linux-$(dpkg --print-architecture).tar.gz" \
        | tar -xz -C /tmp \
    && mv "/tmp/linux-$(dpkg --print-architecture)/helm" /usr/local/bin/helm \
    && rm -rf "/tmp/linux-$(dpkg --print-architecture)" \
    && helm version --short \
    && nats-server --version

ARG UV_VERSION=0.12.22
ARG BUN_VERSION=1.3.14
RUN curl -fsSL "https://astral.sh/uv/${UV_VERSION}/install.sh" | sh \
    && ln -sf /root/.local/bin/uv /usr/local/bin/uv \
    && uv --version
RUN curl -fsSL https://bun.sh/install | BUN_INSTALL=/usr/local/bun bash -s -- "bun-v${BUN_VERSION}" \
    && ln -sf /usr/local/bun/bin/bun /usr/local/bin/bun \
    && ln -sf /usr/local/bun/bin/bunx /usr/local/bin/bunx \
    && bun --version
RUN --mount=type=cache,target=/root/.cache/uv \
    uv python install 3.12 \
    && uv venv /opt/awscli --python 3.12 \
    && uv pip install --python /opt/awscli/bin/python awscli \
    && ln -sf /opt/awscli/bin/aws /usr/local/bin/aws \
    && aws --version

# Link the many Rust test executables with mold. Keep release images on
# the toolchain linker. Verify the archive before extracting the binary.
ARG MOLD_VERSION=3.0.0
RUN set -eu; \
    case "$(uname -m)" in \
        x86_64) sha=6c90d4a474c7c0409dfb575be03a5345878ac14fdba18de8b40fa58c60121189 ;; \
        aarch64) sha=52c759d3689babaea4c42af2f31062a74ab83e17ffb5a8090232534c67b70577 ;; \
        *) exit 0 ;; \
    esac; \
    name="mold-${MOLD_VERSION}-$(uname -m)-linux"; \
    curl -fsSL --retry 3 "https://github.com/rui314/mold/releases/download/v${MOLD_VERSION}/$name.tar.gz" -o /tmp/mold.tar.gz; \
    echo "$sha  /tmp/mold.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/mold.tar.gz -C /usr/local/bin --strip-components=2 "$name/bin/mold"; \
    ln -s mold /usr/local/bin/ld.mold; \
    rm /tmp/mold.tar.gz; \
    ld.mold --version

# Rustup resolves the workspace channel separately from the base image's
# default compiler, even when both resolve to the same patch release.
RUN --mount=type=bind,source=rust-toolchain.toml,target=/rust-toolchain.toml \
    cd / && rustup toolchain install --profile minimal --no-self-update

RUN --network=none --mount=type=bind,source=rust-toolchain.toml,target=/rust-toolchain.toml \
    cd / && export RUSTUP_AUTO_INSTALL=0 \
    && rustc --version && cargo --version \
    && cargo fmt --version && cargo clippy --version
