# daimyo-harness-omp: the TypeScript SDK harness runner driving omp
# (`omp -p --mode json`) for declarative agents (spec §6.3, M7 Y5).
#
# Build from the repository root:
#   buildah bud -f harness/omp/Dockerfile .
#
# omp talks to the sidecar's model grant through a `daimyo` provider on the
# OpenAI chat completions API (models.yml under PI_CODING_AGENT_DIR, written
# by the runner); no key is ever in the image or the VM. omp needs Bun
# >= 1.4.4. Task pods run as uid 65534 with a read-only root filesystem, so
# everything the CLI writes lives under /workspace/.daimyo/harness. The
# `verify` stage runs the runner tests.
#
# Side build (tag harness-1031-ask): the recipe of harness-omp-18.14.1 (stock
# omp 18.14.1, published package, bundled bin, the 65,536-token driver fix) with
# main's SDK runner, which adds ask_user. It carries no background-jobs module:
# agents that enable background jobs still need main's patched 18.13.0 harness.

FROM docker.io/oven/bun:1.4.4-slim AS runtime
# Pinned: bump deliberately and rebuild.
ARG OMP_VERSION=18.14.1
# The `kubernetes` grant (§ spec: gitlab identities and kubernetes grant)
# hands the agent a kubeconfig for the sidecar's API-server proxy and
# expects the real client: kubectl ships in the image, like git. Pinned to
# the cluster's minor and checksum-verified; bump deliberately.
ARG KUBECTL_VERSION=v1.36.5
ARG TARGETARCH=amd64
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq procps ripgrep \
    && rm -rf /var/lib/apt/lists/*
RUN set -eux; \
    curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl"; \
    curl -fsSLo /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256"; \
    echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/kubectl; \
    kubectl version --client
ENV BUN_INSTALL=/opt/bun
RUN bun add --global "@oh-my-pi/pi-coding-agent@${OMP_VERSION}" \
    && HOME=/tmp omp --version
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
RUN HOME=/tmp bun test tests/harness.test.ts tests/harness-omp.test.ts tests/omp-session.test.ts tests/omp-driver.test.ts tests/permission-extension.test.ts tests/harness-model-slots.test.ts \
    && HOME=/tmp omp --version > /omp-verified

FROM runtime
COPY --from=verify /omp-verified /opt/daimyo/omp-verified
