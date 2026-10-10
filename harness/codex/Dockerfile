# daimyo-harness-codex: the TypeScript SDK harness runner driving Codex
# (`codex exec --json`) for declarative agents (spec §6.3, M7 Y5).
#
# Build from the repository root:
#   buildah bud -f harness/codex/Dockerfile .
#
# Codex talks to the sidecar's model grant through a `daimyo` provider on
# the OpenAI Responses API (written into CODEX_HOME by the runner); no key is
# ever in the image or the VM. Task pods run as uid 65534 with a read-only
# root filesystem, so everything the CLI writes lives under
# /workspace/.daimyo/harness. The `verify` stage runs the runner tests.

ARG BUN_IMAGE=docker.io/oven/bun:1.3.14-slim
ARG NODE_IMAGE=docker.io/library/node:22-bookworm-slim

FROM ${BUN_IMAGE} AS bun

FROM ${NODE_IMAGE} AS runtime
# Pinned: bump deliberately and rebuild.
ARG CODEX_VERSION=0.125.0
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq procps ripgrep \
    && rm -rf /var/lib/apt/lists/*
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
RUN npm install --global --no-fund --no-audit "@openai/codex@${CODEX_VERSION}" \
    && npm cache clean --force \
    && codex --version
WORKDIR /opt/daimyo/sdk
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock ./
RUN bun install --frozen-lockfile --production
COPY sdk/typescript/daimyo-agent-sdk/src ./src
RUN mkdir -p /workspace && chown 65534:65534 /workspace
USER 65534:65534
ENV HOME=/workspace/.daimyo/harness/home \
    DAIMYO_WORKSPACE=/workspace \
    BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
WORKDIR /workspace
EXPOSE 8080
CMD ["bun", "/opt/daimyo/sdk/src/harness/main.ts"]

FROM runtime AS verify
USER root
COPY sdk/typescript/daimyo-agent-sdk/tests /opt/daimyo/sdk/tests
COPY sdk/typescript/daimyo-agent-sdk/fixtures /opt/daimyo/sdk/fixtures
WORKDIR /opt/daimyo/sdk
RUN HOME=/tmp bun test tests/harness.test.ts tests/harness-codex.test.ts \
    && codex --version > /codex-verified

FROM runtime
COPY --from=verify /codex-verified /opt/daimyo/codex-verified
