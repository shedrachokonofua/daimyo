# The `shell` sandbox class (§10.2): Debian slim with git, curl, bash, Python,
# Node and Bun.
#
# The sandbox service references this image by digest from a `SandboxClass`, so
# the tag is only a build artefact; rebuild and re-pin to roll forward.
#
#   docker build -t daimyo/sandbox-shell:dev deploy/images/shell

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        curl \
        git \
        nodejs \
        npm \
        python3 \
        unzip \
    && rm -rf /var/lib/apt/lists/*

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
