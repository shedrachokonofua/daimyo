# Build from the repository root:
#   docker build -f examples/echo-agent-ts/Dockerfile .
FROM docker.io/oven/bun:1.3.14-slim AS build

WORKDIR /repo
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock* ./sdk/typescript/daimyo-agent-sdk/
WORKDIR /repo/sdk/typescript/daimyo-agent-sdk
RUN bun install --frozen-lockfile 2>/dev/null || bun install
COPY sdk/typescript/daimyo-agent-sdk/src /repo/sdk/typescript/daimyo-agent-sdk/src
COPY sdk/typescript/daimyo-agent-sdk/fixtures /repo/sdk/typescript/daimyo-agent-sdk/fixtures

WORKDIR /repo/examples/echo-agent-ts
COPY examples/echo-agent-ts/package.json examples/echo-agent-ts/tsconfig.json examples/echo-agent-ts/agent.ts ./
RUN bun install && bunx tsc --noEmit

FROM docker.io/oven/bun:1.3.14-slim

RUN useradd --create-home --uid 10001 daimyo \
    && mkdir -p /repo/sdk/typescript /repo/examples/echo-agent-ts \
    && chown -R daimyo:daimyo /repo

USER daimyo
WORKDIR /repo/examples/echo-agent-ts

COPY --from=build --chown=daimyo:daimyo /repo/sdk/typescript/daimyo-agent-sdk /repo/sdk/typescript/daimyo-agent-sdk
COPY --from=build --chown=daimyo:daimyo /repo/examples/echo-agent-ts/node_modules ./node_modules
COPY --chown=daimyo:daimyo examples/echo-agent-ts/agent.ts examples/echo-agent-ts/package.json ./

ENV BUN_RUNTIME_TRANSPILER_CACHE_PATH="/home/daimyo/.cache/bun"
EXPOSE 8080
CMD ["bun", "agent.ts"]
