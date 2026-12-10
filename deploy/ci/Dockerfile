# Daimyo CI base image: the toolchain every check/test job needs.
#
#   rust:1.97-bookworm  — matches rust-toolchain.toml (fmt, clippy, cargo)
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
#
# Rebuilt by the `build:ci` job when this directory changes; check/test jobs
# run on the image that change produced (via `needs`, optional when skipped).

FROM docker.io/library/rust:1.97-bookworm

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        postgresql-client

COPY --from=docker.io/library/nats:2.11-alpine /usr/local/bin/nats-server /usr/local/bin/nats-server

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
