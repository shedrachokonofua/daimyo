# daimyo-harness-strands: the in-process AWS Strands harness runner
# (`@strands-agents/harness` + `@strands-agents/sdk` on Bun) for declarative
# agents (spec §6.3).
#
# Build from the repository root:
#   buildah bud -f harness/strands/Dockerfile .
#
# Strands talks to the sidecar's model grant through a pass-through proxy on
# the OpenAI Chat Completions API; no key is ever in the image or the VM.
# Task pods run as uid 65534 with a read-only root filesystem, so session
# snapshots, skills and temp files live under /workspace/.daimyo/harness.
# The `verify` stage runs the real Strands runner end to end against a fake
# OpenAI Chat Completions server and a fake MCP server.

FROM docker.io/oven/bun:1.5.0-slim@sha256:87bb0c95059d336a4f0eeb75385e4035a6027e7323ac0d91587c2fa83e44123d AS runtime
ARG KUBECTL_VERSION=v1.36.5
ARG TARGETARCH=amd64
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

WORKDIR /opt/daimyo/sdk/typescript/daimyo-agent-sdk
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock ./
RUN --mount=type=cache,target=/root/.bun/install/cache \
    bun install --frozen-lockfile --production
COPY sdk/typescript/daimyo-agent-sdk/src ./src

WORKDIR /opt/daimyo/harness/strands
COPY harness/strands/package.json harness/strands/bun.lock ./
RUN --mount=type=cache,target=/root/.bun/install/cache \
    bun install --frozen-lockfile --production
COPY harness/strands/continuation.ts harness/strands/main.ts harness/strands/strands-runner.ts harness/strands/result-enrich.ts harness/strands/image-normalize.ts ./

# `tool`: the task's MCP tools from the shell, files by path (spec §9.6).
RUN printf '#!/bin/sh\nexec bun /opt/daimyo/sdk/typescript/daimyo-agent-sdk/src/tool.ts "$@"\n' > /usr/local/bin/tool \
    && chmod 0755 /usr/local/bin/tool

# CVE-2026-137199: every cross-spawn copy must be >=7.1.2 <8.0.0, and strands must find at least one.
# This guard keeps cross-spawn versions below 7.1.2 (or outside 7.x) out of the image.
RUN bun -e ' \
    import { readFileSync } from "node:fs"; \
    const found = Bun.spawnSync(["find", "/", "-xdev", "-path", "*/cross-spawn/package.json", "-print0"], { stdout: "pipe", stderr: "pipe" }); \
    if (found.exitCode !== 0) { console.error("find failed:", found.stderr.toString()); process.exit(1); } \
    const manifests = found.stdout.toString().split("\0").filter(Boolean); \
    if (manifests.length === 0) { console.error("no cross-spawn found, so the check proves nothing"); process.exit(1); } \
    for (const manifest of manifests) { \
        const pkg = JSON.parse(readFileSync(manifest, "utf8")); \
        if (typeof pkg?.version !== "string" || !Bun.semver.satisfies(pkg.version, ">=7.1.2 <8.0.0")) { \
            console.error(`disallowed cross-spawn ${String(pkg?.version)}: ${manifest}`); process.exit(1); \
        } \
    } \
    console.log(`cross-spawn guard ok (${manifests.length} copies)`); \
'

RUN mkdir -p /workspace && chown 65534:65534 /workspace
USER 65534:65534
ENV HOME=/workspace/.daimyo/harness/home \
    DAIMYO_WORKSPACE=/workspace \
    BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
WORKDIR /workspace
EXPOSE 8080
CMD ["bun", "/opt/daimyo/harness/strands/main.ts"]

FROM runtime AS verify
USER root
COPY sdk/typescript/daimyo-agent-sdk/tests/frames.ts /opt/daimyo/sdk/typescript/daimyo-agent-sdk/tests/frames.ts
COPY sdk/typescript/daimyo-agent-sdk/tests/fake-openai.ts /opt/daimyo/sdk/typescript/daimyo-agent-sdk/tests/fake-openai.ts
COPY sdk/typescript/daimyo-agent-sdk/tests/fake-mcp.ts /opt/daimyo/sdk/typescript/daimyo-agent-sdk/tests/fake-mcp.ts
COPY sdk/typescript/daimyo-agent-sdk/tests/harness-run.ts /opt/daimyo/sdk/typescript/daimyo-agent-sdk/tests/harness-run.ts
COPY harness/strands/strands-runner.test.ts harness/strands/result-enrich.test.ts harness/strands/image-normalize.test.ts /opt/daimyo/harness/strands/
WORKDIR /opt/daimyo/harness/strands
# Disable OTel trace export during build-time verify so @strands-agents/sdk does not inject _meta.traceparent into MCP test args.
RUN env | grep -iE 'otel|trace' || true \
    && OTEL_TRACES_EXPORTER=none OTEL_SDK_DISABLED=true env -u TRACEPARENT -u TRACESTATE HOME=/tmp bun test strands-runner.test.ts result-enrich.test.ts image-normalize.test.ts \
    && echo "strands-0.6.0" > /strands-verified

FROM runtime
COPY --from=verify /strands-verified /opt/daimyo/strands-verified
