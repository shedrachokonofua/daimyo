# The `browser` sandbox class (§10.2): the shell image plus Playwright with
# Chromium and the system libraries Chromium needs.
#
#   docker build -t daimyo/sandbox-browser:dev deploy/images/browser
#
# The base image is a build argument so the two images can be built and tagged
# independently; `scripts/e2e-m3.sh` builds the shell image first and passes it
# here.

ARG SHELL_IMAGE=daimyo/sandbox-shell:dev
FROM ${SHELL_IMAGE}

USER root

# Chromium's shared-library dependencies on Debian bookworm.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        libasound2 \
        libatk-bridge2.0-0 \
        libatk1.0-0 \
        libatspi2.0-0 \
        libcairo2 \
        libcups2 \
        libdbus-1-3 \
        libdrm2 \
        libgbm1 \
        libglib2.0-0 \
        libnspr4 \
        libnss3 \
        libpango-1.0-0 \
        libx11-6 \
        libxcb1 \
        libxcomposite1 \
        libxdamage1 \
        libxext6 \
        libxfixes3 \
        libxkbcommon0 \
        libxrandr2 \
        xvfb \
    && rm -rf /var/lib/apt/lists/*

# Playwright and its Chromium build, installed system-wide so both node and
# python agents can drive it. PLAYWRIGHT_BROWSERS_PATH is /ms-playwright: the
# runtime mounts an emptyDir over /workspace, which would shadow a browsers
# directory kept there.
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN mkdir -p /ms-playwright \
    && npm install -g playwright \
    && PLAYWRIGHT_BROWSERS_PATH=/ms-playwright playwright install chromium \
    && chown -R 10001:10001 /ms-playwright \
    && chmod -R a+rX /ms-playwright

USER 10001
WORKDIR /workspace
