# The `shell` sandbox class (§10.2): Debian slim with git, curl, bash, Python,
# Node and Bun.
#
# The sandbox service references this image by digest from a `SandboxClass`, so
# the tag is only a build artefact; rebuild and re-pin to roll forward.
#
#   docker build -t daimyo/sandbox-shell:dev deploy/images/shell

FROM docker.io/library/debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c

# Playwright (installed in the browser image built FROM this one) needs
# Node >= 20; bookworm ships Node 18, so take the active LTS from nodesource
# (whose `nodejs` package already bundles npm).
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        curl \
        git \
        nodejs \
        python3 \
        unzip

# Bun: the official installer honours BUN_INSTALL, so the binary lands outside
# any home directory and stays on PATH for the non-root user below.
ENV BUN_INSTALL=/usr/local/bun
RUN curl -fsSL https://bun.sh/install | bash \
    && ln -sf /usr/local/bun/bin/bun /usr/local/bin/bun

# The sandbox service runs every sandbox pod as uid 10001 with /workspace as the
# only writable volume (§10.1), so that is this image's user and workdir.
RUN useradd --system --uid 10001 --home-dir /workspace --shell /bin/bash sandbox

WORKDIR /workspace
USER 10001

CMD ["sleep", "infinity"]
