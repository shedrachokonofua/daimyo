# The `browser` sandbox class (§10.2): the shell image plus Playwright with
# Chromium and the system libraries Chromium needs.
#
#   docker build -t daimyo/sandbox-browser:dev deploy/images/browser
#
# The base image is a build argument so the two images can be built and tagged
# independently; CI (`build:sandbox-browser`) builds the shell image first and
# passes it here.

ARG SHELL_IMAGE=daimyo/sandbox-shell:dev
FROM ${SHELL_IMAGE}

USER root

# Chromium's shared-library dependencies on Debian bookworm, plus pip for the
# Python Playwright package below.
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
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
        python3-pip \
        xvfb

# Playwright and its Chromium build, installed system-wide so both node and
# python scripts can drive it: the npm package (global, on NODE_PATH so a plain
# `require("playwright")` resolves) and the Python package (system
# site-packages, for `from playwright.sync_api import ...`). Both are pinned to
# the same release so they agree on the one Chromium revision installed under
# PLAYWRIGHT_BROWSERS_PATH. That is /ms-playwright: the runtime mounts an
# emptyDir over /workspace, which would shadow a browsers directory kept there.
ARG PLAYWRIGHT_VERSION=1.57.0
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright \
    NODE_PATH=/usr/lib/node_modules
RUN --mount=type=cache,target=/root/.npm \
    --mount=type=cache,target=/root/.cache/pip \
    mkdir -p /ms-playwright \
    && npm install -g "playwright@${PLAYWRIGHT_VERSION}" \
    && pip3 install --break-system-packages "playwright==${PLAYWRIGHT_VERSION}" \
    && playwright install chromium \
    && chown -R 10001:10001 /ms-playwright \
    && chmod -R a+rX /ms-playwright \
    && python3 -c "import playwright.sync_api" \
    && node -e "require('playwright')"

USER 10001
WORKDIR /workspace
