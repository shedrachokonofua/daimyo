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

FROM docker.io/oven/bun:1.4.4-slim AS runtime
# Bump the package manifest, lock, patches and patch.sha256 together deliberately.
ARG OMP_VERSION=18.14.1
# The `kubernetes` grant (§ spec: gitlab identities and kubernetes grant)
# hands the agent a kubeconfig for the sidecar's API-server proxy and
# expects the real client: kubectl ships in the image, like git. Pinned to
# the cluster's minor and checksum-verified; bump deliberately.
ARG KUBECTL_VERSION=v1.36.5
ARG TARGETARCH=amd64
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq patch procps ripgrep \
    && rm -rf /var/lib/apt/lists/*
RUN set -eux; \
    curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl"; \
    curl -fsSLo /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256"; \
    echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/kubectl; \
    kubectl version --client
WORKDIR /opt/daimyo/omp
COPY harness/omp/package.json harness/omp/bun.lock ./
RUN bun install --frozen-lockfile --production
COPY harness/omp/patches/18.14.1 /tmp/omp-patch/18.14.1
COPY harness/omp/patch.sha256 /tmp/omp-patch/patch.sha256
# The lock pins every package tarball by integrity, and the reviewed patch
# applies only to those exact sources (--fuzz=0). daimyo-reader-policy.patch
# keeps assistant reasoning out of snapcompact archives for the `daimyo`
# provider: its gateway aliases may route to Claude, whose
# `reasoning_extraction` classifier refuses archived reasoning, and they carry
# no identity for omp's Claude rule to match. The wrapper runs omp from
# source, so the patched module is what executes, never the stock bundled bin.
RUN set -eux; \
    cd /tmp/omp-patch; \
    sha256sum -c patch.sha256; \
    modules=/opt/daimyo/omp/node_modules; \
    test "$(jq -r .version "${modules}/@oh-my-pi/pi-coding-agent/package.json")" = "${OMP_VERSION}"; \
    test "$(jq -r .version "${modules}/@oh-my-pi/snapcompact/package.json")" = "${OMP_VERSION}"; \
    test "$(find "${modules}" -path '*/@oh-my-pi/snapcompact/package.json' | wc -l)" = 1; \
    patch --fuzz=0 --forward -p1 -d "${modules}/@oh-my-pi/snapcompact" < "/tmp/omp-patch/${OMP_VERSION}/daimyo-reader-policy.patch"; \
    printf '#!/bin/sh\nexec bun "%s/src/cli.ts" "$@"\n' "${modules}/@oh-my-pi/pi-coding-agent" > /usr/local/bin/omp; \
    chmod 0755 /usr/local/bin/omp; \
    rm -rf /tmp/omp-patch; \
    HOME=/tmp omp --version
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
COPY harness/omp/smoke-reader-policy.ts /tmp/smoke-reader-policy.ts
WORKDIR /opt/daimyo/sdk
RUN HOME=/tmp bun test tests/harness.test.ts tests/harness-omp.test.ts \
    && HOME=/tmp bun /tmp/smoke-reader-policy.ts /opt/daimyo/omp/node_modules/@oh-my-pi/pi-coding-agent \
    && HOME=/tmp omp --version > /omp-verified

FROM runtime
COPY --from=verify /omp-verified /opt/daimyo/omp-verified
