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

ARG BUN_IMAGE=docker.io/oven/bun:1.5.0-slim@sha256:87bb0c95059d336a4f0eeb75385e4035a6027e7323ac0d91587c2fa83e44123d
ARG NODE_IMAGE=docker.io/library/node:22-bookworm-slim

FROM ${BUN_IMAGE} AS bun

FROM ${NODE_IMAGE} AS runtime
# Pinned: bump deliberately and rebuild; the verify stage re-checks the stream.
ARG CLAUDE_CODE_VERSION=2.1.123
# The `kubernetes` grant (gitlab identities and kubernetes grant spec) hands
# the agent a kubeconfig for the sidecar's API-server proxy and expects the
# real client: kubectl ships in the image, like git. Pinned to the cluster's
# minor and checksum-verified; bump deliberately.
ARG KUBECTL_VERSION=v1.36.5
ARG TARGETARCH=amd64
# The base image's npm 10 bundles cross-spawn 7.0.6; npm 11 does not use it.
ARG NPM_VERSION=11.21.3
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq procps ripgrep
RUN set -eux; \
    curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl"; \
    curl -fsSLo /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256"; \
    echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/kubectl; \
    kubectl version --client
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
RUN --mount=type=cache,target=/root/.npm \
    npm install --global --no-fund --no-audit "npm@${NPM_VERSION}" \
    && npm --version
RUN --mount=type=cache,target=/root/.npm \
    npm install --global --no-fund --no-audit "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" \
    && claude --version
COPY harness/claude-code/install-native-jobs.ts /opt/daimyo/install-claude-native-jobs.ts
RUN bun /opt/daimyo/install-claude-native-jobs.ts "$(npm root -g)/@anthropic-ai/claude-code/bin/claude.exe" /opt/daimyo/claude /usr/local/bin/claude \
    && claude --version
WORKDIR /opt/daimyo/sdk
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock ./
RUN --mount=type=cache,target=/root/.bun/install/cache \
    bun install --frozen-lockfile --production
COPY sdk/typescript/daimyo-agent-sdk/src ./src
# CVE-2026-137199: no directory may hold a cross-spawn older than 7.1.2.
RUN set -eu; \
    manifests="$(find / -xdev -path '*/cross-spawn/package.json')"; \
    for manifest in $manifests; do \
        version="$(jq -er .version "$manifest")"; \
        dpkg --compare-versions "$version" ge 7.1.2 \
            || { echo "old cross-spawn $version: $manifest" >&2; exit 1; }; \
    done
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
