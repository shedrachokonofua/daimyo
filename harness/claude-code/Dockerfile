# daimyo-harness-claude-code: the TypeScript SDK harness runner driving
# Claude Code headless for declarative agents (spec §6.3, M7 Y5).
#
# Build from the repository root:
#   buildah bud -f harness/claude-code/Dockerfile .
#
# The image runs `src/harness/main.ts`, which reads the revision's rendered
# harness config from DAIMYO_CONFIG and serves the agent contract on 8080.
# Claude Code reaches models only through the sidecar's model grant
# (DAIMYO_MODEL_BASE_URL); no key is ever in the image or the VM. Task pods
# run as uid 65534 with a read-only root filesystem, so everything the CLI
# writes lives under /workspace/.daimyo/harness.
#
# The `verify` stage runs the real CLI through the runner against a fake
# Anthropic endpoint (tests/harness-claude.test.ts); the final image copies
# its marker, so a CLI upgrade that breaks the stream mapping fails the build.

ARG BUN_IMAGE=docker.io/oven/bun:1.3.14-slim
ARG NODE_IMAGE=docker.io/library/node:22-bookworm-slim

FROM ${BUN_IMAGE} AS bun

FROM ${NODE_IMAGE} AS runtime
# Pinned: bump deliberately and rebuild; the verify stage re-checks the stream.
ARG CLAUDE_CODE_VERSION=2.1.123
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq procps ripgrep \
    && rm -rf /var/lib/apt/lists/*
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
RUN npm install --global --no-fund --no-audit "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" \
    && npm cache clean --force \
    && claude --version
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
RUN HOME=/tmp bun test tests/harness.test.ts tests/harness-claude.test.ts \
    && claude --version > /claude-code-verified

FROM runtime
COPY --from=verify /claude-code-verified /opt/daimyo/claude-code-verified
