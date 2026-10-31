# daimyo-harness-omp: the TypeScript SDK harness runner driving omp
# (`omp --mode rpc`) for declarative agents (spec §6.3, M7 Y5).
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
# Bump the package manifest, lock, source checksums and patches together deliberately.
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
COPY harness/omp/upstream-source.sha256 /tmp/omp-upstream-source.sha256
COPY harness/omp/patches/18.14.1 /tmp/omp-patch/18.14.1
COPY harness/omp/patch.sha256 /tmp/omp-patch/patch.sha256
# The lock pins the npm tarball and every transitive package. Independently
# verify the installed metadata and all source files (not the unused bundle)
# before applying the checksum-pinned patch. source-inputs.sha256 hashes sorted
# relative src paths and contents; regenerate from an untouched published
# package on bumps. Update patch.sha256 whenever the reviewed patch changes.
# The reader policy also excludes assistant reasoning from snapcompact archives
# for daimyo gateway aliases, which may route to Claude without its identity.
# The wrapper bypasses the stock bundled bin and resolves imports from the
# frozen installation's node_modules, never Bun's mutable global directory.
RUN set -eux; \
    cd /tmp/omp-patch; \
    sha256sum -c patch.sha256; \
    root=/opt/daimyo/omp/node_modules/@oh-my-pi/pi-coding-agent; \
    modules=/opt/daimyo/omp/node_modules; \
    test "$(jq -r .version "${modules}/@oh-my-pi/snapcompact/package.json")" = "${OMP_VERSION}"; \
    test "$(find "${modules}" -path '*/@oh-my-pi/snapcompact/package.json' | wc -l)" = 1; \
    cd "${root}"; \
    test "$(jq -r .name package.json)" = '@oh-my-pi/pi-coding-agent'; \
    test "$(jq -r .version package.json)" = "${OMP_VERSION}"; \
    find src -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > source-inputs.sha256; \
    sha256sum -c /tmp/omp-upstream-source.sha256; \
    rm source-inputs.sha256; \
    patch --fuzz=0 --forward -p1 < "/tmp/omp-patch/${OMP_VERSION}/daimyo-jobs.patch"; \
    patch --fuzz=0 --forward -p1 -d "${modules}/@oh-my-pi/snapcompact" < "/tmp/omp-patch/${OMP_VERSION}/daimyo-reader-policy.patch"; \
    test -f src/cli.ts; \
    printf '#!/bin/sh\nexec bun "%s/src/cli.ts" "$@"\n' "${root}" > /usr/local/bin/omp; \
    chmod 0755 /usr/local/bin/omp; \
    rm -rf /tmp/omp-patch /tmp/omp-upstream-source.sha256; \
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
COPY harness/omp/smoke-jobs.ts /tmp/smoke-jobs.ts
COPY harness/omp/smoke-origin.ts /tmp/smoke-origin.ts
COPY harness/omp/smoke-reader-policy.ts /tmp/smoke-reader-policy.ts
WORKDIR /opt/daimyo/sdk
RUN HOME=/tmp bun test tests/harness.test.ts tests/harness-omp.test.ts tests/session-jobs.test.ts tests/omp-driver.test.ts tests/permission-extension.test.ts \
    && HOME=/tmp bun /tmp/smoke-jobs.ts \
    && HOME=/tmp bun /tmp/smoke-origin.ts /opt/daimyo/omp/node_modules/@oh-my-pi/pi-coding-agent \
    && HOME=/tmp bun /tmp/smoke-reader-policy.ts /opt/daimyo/omp/node_modules/@oh-my-pi/pi-coding-agent \
    && HOME=/tmp omp --version > /omp-verified

FROM runtime
COPY --from=verify /omp-verified /opt/daimyo/omp-verified
