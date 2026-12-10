# Build from the repository root:
#   docker build -f examples/echo-agent-ts/Dockerfile .
#
# The runtime files are root-owned and world-readable: Daimyo runs agent
# containers as uid 65534 with a read-only root filesystem, so nothing may
# depend on a home directory or a writable image path (the Bun transpiler
# cache is off). The `verify` stage imports the agent module as uid 65534, so
# a module the runtime user cannot read fails the build instead of the task.
FROM docker.io/oven/bun:1.3.14-slim AS build

WORKDIR /repo
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock* ./sdk/typescript/daimyo-agent-sdk/
WORKDIR /repo/sdk/typescript/daimyo-agent-sdk
RUN --mount=type=cache,target=/root/.bun/install/cache \
    bun install --frozen-lockfile 2>/dev/null || bun install
COPY sdk/typescript/daimyo-agent-sdk/src /repo/sdk/typescript/daimyo-agent-sdk/src
COPY sdk/typescript/daimyo-agent-sdk/fixtures /repo/sdk/typescript/daimyo-agent-sdk/fixtures

WORKDIR /repo/examples/echo-agent-ts
COPY examples/echo-agent-ts/package.json examples/echo-agent-ts/tsconfig.json examples/echo-agent-ts/agent.ts ./
RUN --mount=type=cache,target=/root/.bun/install/cache \
    bun install && bunx tsc --noEmit

FROM docker.io/oven/bun:1.3.14-slim AS runtime
WORKDIR /repo/examples/echo-agent-ts
COPY --from=build /repo/sdk/typescript/daimyo-agent-sdk /repo/sdk/typescript/daimyo-agent-sdk
COPY --from=build /repo/examples/echo-agent-ts/node_modules ./node_modules
COPY examples/echo-agent-ts/agent.ts examples/echo-agent-ts/package.json ./
RUN chmod -R a+rX /repo
ENV BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
USER 65534:65534
EXPOSE 8080
CMD ["bun", "agent.ts"]

# argv[1] is overwritten so agent.ts does not take the serve branch.
FROM runtime AS verify
RUN test "$(id -u)" = 65534 \
    && bun -e 'process.argv[1] = "verify"; const { agent } = await import("/repo/examples/echo-agent-ts/agent.ts"); if (!agent) process.exit(1);' \
    && touch /tmp/verified

FROM runtime
COPY --from=verify /tmp/verified /repo/examples/echo-agent-ts/.verified
