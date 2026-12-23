# daimyo-workflow-runner: the built-in agent that executes script workflows
# (spec §11.5). TypeScript runs on Bun; Python scripts run on the interpreter
# below. The runner sees only the SDK globals and the sidecar's Daimyo API.
#
# Build from the repository root:
#   buildah bud -f harness/workflow-runner/Dockerfile .
FROM docker.io/oven/bun:1.5.0-slim@sha256:87bb0c95059d336a4f0eeb75385e4035a6027e7323ac0d91587c2fa83e44123d AS runtime
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates perl-base python3
# CVE-2026-13221, CVE-2026-42496, CVE-2026-8376: fixed in perl-base deb13u1.
# This guard keeps perl-base versions below 5.40.1-6+deb13u1 out of the image.
RUN set -eu; \
    status="$(dpkg-query -W -f='${db:Status-Status}' perl-base)"; \
    test "$status" = installed || { echo "perl-base status is '${status}', expected installed" >&2; exit 1; }; \
    version="$(dpkg-query -W -f='${Version}' perl-base)"; \
    test -n "$version" || { echo "perl-base version is empty" >&2; exit 1; }; \
    dpkg --compare-versions "$version" ge 5.40.1-6+deb13u1 \
        || { echo "old perl-base ${version}: need >= 5.40.1-6+deb13u1" >&2; exit 1; }
WORKDIR /opt/daimyo/sdk
COPY sdk/typescript/daimyo-agent-sdk/package.json sdk/typescript/daimyo-agent-sdk/bun.lock ./
RUN --mount=type=cache,target=/root/.bun/install/cache \
    bun install --frozen-lockfile --production
COPY sdk/typescript/daimyo-agent-sdk/src ./src
RUN mkdir -p /workspace && chown 65534:65534 /workspace
USER 65534:65534
ENV HOME=/workspace/.daimyo/runner/home \
    DAIMYO_WORKSPACE=/workspace \
    BUN_RUNTIME_TRANSPILER_CACHE_PATH=0
WORKDIR /workspace
EXPOSE 8080
CMD ["bun", "/opt/daimyo/sdk/src/workflow-runner.ts"]
