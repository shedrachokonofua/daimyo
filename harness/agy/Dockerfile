# daimyo-harness-agy: the TypeScript SDK harness runner driving unmodified
# Google Antigravity CLI (`agy`) headless via stream-json for personal-org
# declarative agents.
#
# Build from the repository root:
#   buildah bud -f harness/agy/Dockerfile .
#
# Unlike claude-code/omp, `agy` authenticates directly with the operator's
# personal Google Antigravity CLI subscription (never proxied through LiteLLM).
# Personal credentials are mounted read-only (e.g. /mnt/agy-auth) exclusively
# in org-personal task pods and copied into the pod's writable workspace home
# at startup so concurrent pods never contend on SQLite WAL/locks.

ARG BUN_IMAGE=docker.io/oven/bun:1.5.0-slim@sha256:87bb0c95059d336a4f0eeb75385e4035a6027e7323ac0d91587c2fa83e44123d
ARG NODE_IMAGE=docker.io/library/node:22-bookworm-slim

FROM ${BUN_IMAGE} AS bun

# Repo toolchain Bun: isolated from the harness SDK's Bun (>= 1.5.0) at
# /opt/daimyo/harness/bin/bun so target repo commands match deploy/ci/Dockerfile
# (1.3.14) or fail fast on a mismatched packageManager / .bun-version.
FROM docker.io/library/debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS repo-bun
ARG BUN_VERSION=1.3.14
ARG BUN_SHA256=951ee2aee855f08595aeec6225226a298d3fea83a3dcd6465c09cbccdf7e848f
ARG TARGETARCH=amd64
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip
RUN set -eux; \
    test "${TARGETARCH}" = "amd64"; \
    mkdir -p "/opt/bun/${BUN_VERSION}/bin"; \
    curl -fsSL -o /tmp/bun.zip \
        "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-x64.zip"; \
    echo "${BUN_SHA256}  /tmp/bun.zip" | sha256sum -c -; \
    unzip -q -j /tmp/bun.zip 'bun-linux-x64/bun' -d "/opt/bun/${BUN_VERSION}/bin"; \
    chmod 0755 "/opt/bun/${BUN_VERSION}/bin/bun"; \
    ln -sf bun "/opt/bun/${BUN_VERSION}/bin/bunx"; \
    printf '%s\n' "${BUN_VERSION}" > /opt/bun/default-version; \
    rm -f /tmp/bun.zip; \
    chmod -R a+rX /opt/bun

FROM ${NODE_IMAGE} AS runtime
ARG AGY_VERSION=1.6.1
ARG AGY_URL="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.6.1-5833254750781440/linux-x64/cli_linux_x64.tar.gz"
ARG AGY_SHA512="30b9f46b8d3574f6b264ea4599d98ef026e32b46e0bcb1605221d8e2796968adf7ab5e5fafefde73719bca5fc3cc481fdc2716061d0463c76961533e3ebcf2c0"
ARG KUBECTL_VERSION=v1.36.5
ARG TARGETARCH=amd64
# The base image's npm 10 bundles cross-spawn 7.0.6; npm 11 does not use it.
ARG NPM_VERSION=11.21.3

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl git jq procps ripgrep libsecret-1-0 dbus-x11
RUN set -eux; \
    curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl"; \
    curl -fsSLo /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256"; \
    echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c -; \
    rm -f /tmp/kubectl.sha256; \
    chmod 0755 /usr/local/bin/kubectl; \
    kubectl version --client
RUN set -eux; \
    curl -fsSLo /tmp/agy.tar.gz "${AGY_URL}"; \
    echo "${AGY_SHA512}  /tmp/agy.tar.gz" | sha512sum -c -; \
    tar -xzf /tmp/agy.tar.gz -C /tmp antigravity; \
    install -m 0755 /tmp/antigravity /usr/local/bin/agy; \
    rm -f /tmp/agy.tar.gz /tmp/antigravity; \
    agy --version
# Keep the harness SDK's Bun off $PATH; agy itself is a native binary.
ENV DAIMYO_HARNESS_BUN=/opt/daimyo/harness/bin/bun
COPY --from=bun /usr/local/bin/bun /opt/daimyo/harness/bin/bun
COPY --from=repo-bun /opt/bun /opt/bun
COPY scripts/bun-version-guard.sh /usr/local/bin/bun
RUN set -eux; \
    chmod 0755 /opt/daimyo/harness/bin/bun /usr/local/bin/bun; \
    ln -sf /opt/daimyo/harness/bin/bun /opt/daimyo/harness/bin/bunx; \
    printf '#!/bin/sh\nexec /usr/local/bin/bun x "$@"\n' > /usr/local/bin/bunx; \
    chmod 0755 /usr/local/bin/bunx; \
    chmod -R a+rX /opt/daimyo/harness /opt/bun
RUN --mount=type=cache,target=/root/.npm \
    npm install --global --no-fund --no-audit "npm@${NPM_VERSION}" \
    && npm --version
WORKDIR /opt/daimyo/sdk
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock ./
RUN --mount=type=cache,target=/root/.bun/install/cache \
    /opt/daimyo/harness/bin/bun install --frozen-lockfile --production
COPY sdk/typescript/daimyo-agent-sdk/src ./src
# CVE-2026-137199: npm must match NPM_VERSION and any cross-spawn copy must be >=7.1.2 <8.0.0.
# This guard keeps npm 10 and cross-spawn versions below 7.1.2 (or outside 7.x) out of the image.
RUN NPM_VERSION="${NPM_VERSION}" /opt/daimyo/harness/bin/bun -e ' \
    import { readFileSync } from "node:fs"; \
    const npmRoot = Bun.spawnSync(["npm", "root", "-g"], { stdout: "pipe", stderr: "pipe" }); \
    if (npmRoot.exitCode !== 0) { console.error("npm root -g failed:", npmRoot.stderr.toString()); process.exit(1); } \
    const rootDir = npmRoot.stdout.toString().trim(); \
    if (!rootDir) { console.error("npm root -g returned empty path"); process.exit(1); } \
    const npmManifest = `${rootDir}/npm/package.json`; \
    const npmPkg = JSON.parse(readFileSync(npmManifest, "utf8")); \
    if (npmPkg?.name !== "npm" || npmPkg?.version !== process.env.NPM_VERSION) { \
        console.error(`unexpected npm ${String(npmPkg?.name)}@${String(npmPkg?.version)}: ${npmManifest}`); process.exit(1); \
    } \
    const found = Bun.spawnSync(["find", "/", "-xdev", "-path", "*/cross-spawn/package.json", "-print0"], { stdout: "pipe", stderr: "pipe" }); \
    if (found.exitCode !== 0) { console.error("find failed:", found.stderr.toString()); process.exit(1); } \
    const manifests = found.stdout.toString().split("\0").filter(Boolean); \
    for (const manifest of manifests) { \
        const pkg = JSON.parse(readFileSync(manifest, "utf8")); \
        if (typeof pkg?.version !== "string" || !Bun.semver.satisfies(pkg.version, ">=7.1.2 <8.0.0")) { \
            console.error(`disallowed cross-spawn ${String(pkg?.version)}: ${manifest}`); process.exit(1); \
        } \
    } \
    console.log(`cross-spawn guard ok (npm@${npmPkg.version}, ${manifests.length} cross-spawn copies)`); \
'
RUN mkdir -p /workspace && chown 65534:65534 /workspace
USER 65534:65534
ENV HOME=/workspace/.daimyo/harness/agy-home \
    DAIMYO_WORKSPACE=/workspace \
    BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
WORKDIR /workspace
EXPOSE 8080
CMD ["/opt/daimyo/harness/bin/bun", "/opt/daimyo/sdk/src/harness/main.ts"]

FROM runtime AS verify
USER root
COPY sdk/typescript/daimyo-agent-sdk/tests /opt/daimyo/sdk/tests
COPY sdk/typescript/daimyo-agent-sdk/fixtures /opt/daimyo/sdk/fixtures
WORKDIR /opt/daimyo/sdk
RUN set -eu; \
    case ":${PATH}:" in *":/opt/daimyo/harness/bin:"*) echo "harness bun leaked onto PATH" >&2; exit 1 ;; esac; \
    test "$(command -v bun)" = /usr/local/bin/bun; \
    expected_bun="$(cat /opt/bun/default-version)"; \
    test "$(bun --version)" = "$expected_bun"; \
    HOME=/tmp /opt/daimyo/harness/bin/bun -e 'if (!Bun.semver.satisfies(Bun.version, ">=1.5.0")) throw new Error(`unexpected harness bun ${Bun.version}`)'; \
    tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT; \
    mkdir -p "$tmp/ok" "$tmp/bad"; \
    printf '{"packageManager":"bun@%s"}\n' "$expected_bun" > "$tmp/ok/package.json"; \
    test "$(cd "$tmp/ok" && bun --version)" = "$expected_bun"; \
    printf '{"packageManager":"bun@9.9.9"}\n' > "$tmp/bad/package.json"; \
    if (cd "$tmp/bad" && bun --version >/dev/null 2>&1); then echo "expected bun version guard mismatch refusal" >&2; exit 1; fi; \
    HOME=/tmp /opt/daimyo/harness/bin/bun test tests/harness.test.ts tests/harness-agy.test.ts; \
    agy --version > /agy-verified

FROM runtime
COPY --from=verify /agy-verified /opt/daimyo/agy-verified
