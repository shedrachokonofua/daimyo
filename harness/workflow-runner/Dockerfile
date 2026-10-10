# daimyo-workflow-runner: the built-in agent that executes script workflows
# (spec §11.5). TypeScript runs on Bun; Python scripts run on the interpreter
# below. The runner sees only the SDK globals and the sidecar's Daimyo API.
#
# Build from the repository root:
#   buildah bud -f harness/workflow-runner/Dockerfile .
FROM docker.io/oven/bun:1.3.14-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates python3 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/daimyo/sdk
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock ./
RUN bun install --frozen-lockfile --production
COPY sdk/typescript/daimyo-agent-sdk/src ./src
RUN mkdir -p /workspace && chown 65534:65534 /workspace
USER 65534:65534
ENV HOME=/workspace/.daimyo/runner/home \
    DAIMYO_WORKSPACE=/workspace \
    BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
WORKDIR /workspace
EXPOSE 8080
CMD ["bun", "/opt/daimyo/sdk/src/workflow-runner.ts"]
