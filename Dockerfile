# Daimyo images (spec §18, plan M1 Task 13).
#
# Four binaries, four distroless runtimes, plus one components stage:
#
#   docker build --target server   -t daimyo-server:latest .
#   docker build --target sidecar  -t daimyo-sidecar:latest .
#   docker build --target ctl      -t daimyoctl:latest .
#   docker build --target molecule -t daimyo-molecule:latest .
#
# The build needs the network once for third-party crates (cached in the
# `cacher` layer until Cargo.toml/Cargo.lock change) but no database:
# `SQLX_OFFLINE=true` compiles every crate against the committed `.sqlx/`
# query cache.
#
# Layout:
#   planner   — `cargo chef prepare` emits the dependency recipe.
#   cacher    — `cargo chef cook --release` compiles third-party deps once;
#               this layer is reused until the manifests change.
#   builder   — compiles the workspace binaries in release.
#   server/sidecar/ctl — `gcr.io/distroless/cc-debian12:nonroot` runtimes.
#
# The runtimes carry no shell, no package manager and no Rust toolchain:
# each holds exactly one binary plus the CA certificates distroless ships.
# All three run as the `nonroot` user (uid 65532) that the base image
# defines.

# Optional prebuilt binary image overrides for CI (defaults keep direct
# `docker build --target <target>` and named-context builds unchanged).
# Optional previous Molecule runner image used to retain the previous
# `molecule-agent.wasm` alongside the new one during rolling upgrades.
ARG PREVIOUS_MOLECULE_IMAGE=no-previous-molecule
ARG SERVER_SOURCE=builder-server
ARG SIDECAR_SOURCE=builder-sidecar
ARG CTL_SOURCE=builder-ctl

# ---------------------------------------------------------------------------
# Extract only the pinned Molecule revision and dependency slice so unrelated
# Cargo.toml edits do not invalidate the molecule-source checkout or wasm
# component builds.
FROM docker.io/library/rust:1.99-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS molecule-rev
WORKDIR /src
COPY Cargo.toml Cargo.toml
COPY scripts/prepare-molecule.sh scripts/prepare-molecule.sh
RUN bash scripts/prepare-molecule.sh --print-revision > /tmp/molecule.rev \
    && bash scripts/prepare-molecule.sh --print-manifest > /tmp/molecule-Cargo.toml

# ---------------------------------------------------------------------------
# Both native dependencies and guest WIT come from this one prepared tree.
FROM docker.io/library/rust:1.99-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS molecule-source
ARG MOLECULE_GIT_URL=https://github.com/shedrachokonofua/molecule.git
WORKDIR /src
COPY --from=molecule-rev /tmp/molecule-Cargo.toml Cargo.toml
COPY scripts/prepare-molecule.sh scripts/prepare-molecule.sh
COPY harness/molecule/patches/ harness/molecule/patches/
RUN MOLECULE_GIT_URL="$MOLECULE_GIT_URL" bash scripts/prepare-molecule.sh

# ---------------------------------------------------------------------------
# Planner: dependency recipe for the chef layer.
# ---------------------------------------------------------------------------
FROM docker.io/library/rust:1.99-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS planner
# Mount the whole download home so concurrent Cargo processes coordinate
# through the same package-cache lock files. Keep installed tools in the image.
ENV CARGO_HOME=/var/cache/cargo
WORKDIR /src
# BuildKit does not inherit the runner's environment. Take the job budget
# as a build argument, leaving direct builds without one at Cargo's default.
ARG CARGO_BUILD_JOBS
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    if [ "${CARGO_BUILD_JOBS+x}" ]; then \
        case "$CARGO_BUILD_JOBS" in ''|0*|*[!0-9]*) echo "Invalid CARGO_BUILD_JOBS" >&2; exit 1 ;; esac; \
        echo "Cargo image job limit $CARGO_BUILD_JOBS"; \
    fi \
    && cargo install --root /usr/local/cargo --locked --version 0.1.71 cargo-chef
COPY Cargo.toml Cargo.lock ./
COPY .cargo/config.toml .cargo/config.toml
COPY --from=molecule-source /src/.daimyo-sources/molecule/ .daimyo-sources/molecule/
COPY crates/ crates/
COPY bins/ bins/
RUN cargo chef prepare --recipe-path /tmp/recipe.json

# ---------------------------------------------------------------------------
# Cacher: third-party deps compiled once, reused across source edits.
# ---------------------------------------------------------------------------
FROM docker.io/library/rust:1.99-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS cacher
ENV CARGO_HOME=/var/cache/cargo
WORKDIR /src
ENV SQLX_OFFLINE=true \
    CARGO_TERM_COLOR=never
COPY --from=planner /usr/local/cargo/bin/cargo-chef /usr/local/cargo/bin/cargo-chef
COPY --from=planner /tmp/recipe.json /tmp/recipe.json
COPY Cargo.toml Cargo.lock ./
COPY .cargo/config.toml .cargo/config.toml
COPY --from=molecule-source /src/.daimyo-sources/molecule/ .daimyo-sources/molecule/
# CI maintains separate registry caches. Match the final Cargo targets so
# a native cache miss does not compile Wasmtime. Direct builds keep all bins.
ARG DAIMYO_COOK=all
ARG CARGO_BUILD_JOBS
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    case "$DAIMYO_COOK" in \
        native) set -- --bin daimyo-server --bin daimyoctl --bin daimyo-sidecar ;; \
        molecule) set -- --bin daimyo-molecule ;; \
        all) set -- ;; \
        *) exit 1 ;; \
    esac \
    && cargo chef cook --release --recipe-path /tmp/recipe.json "$@"
# Chef synthesizes path-dependency stubs; restore the real patched host/WIT
# before any binary builder inherits this stage.
COPY --from=molecule-source /src/.daimyo-sources/molecule/ .daimyo-sources/molecule/

# ---------------------------------------------------------------------------
# The .sqlx query cache is required for offline compilation.
FROM cacher AS native-sources
# cargo-chef substitutes synthetic workspace versions when it cooks. Restore
# the real manifest and lockfile before embedding package versions.
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY bins/ bins/
COPY .sqlx/ .sqlx/

# One Cargo invocation shares the server and CLI dependency graph. Keep the
# chef layer above, but avoid exporting another workspace target directory
# in the registry cache. The sidecar shares this build on main and tags.
FROM native-sources AS native-compiler
ARG DAIMYO_GIT_SHA
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    cargo build --release --locked --bin daimyo-server --bin daimyoctl --bin daimyo-sidecar \
    && RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --locked \
       -p daimyo-exec --target x86_64-unknown-linux-gnu \
    && mkdir /out \
    && mv target/release/daimyo-server target/release/daimyoctl target/release/daimyo-sidecar /out/ \
    && mv target/x86_64-unknown-linux-gnu/release/daimyo-exec /out/ \
    && strip /out/* \
    && rm -rf target

# Match the paths used by the runtime COPY instructions below. CI passes
# this export back to BuildKit as a named context for each builder stage.
FROM scratch AS native-binaries
COPY --from=native-compiler /out/ /src/target/release/

# Direct docker builds still compile just the requested binary.
# The sidecar image also carries the static daimyo-exec that swarm sandbox
# pods install into their containers (any class image, any libc).
FROM native-sources AS builder-sidecar
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    cargo build --release --bin daimyo-sidecar \
    && strip target/release/daimyo-sidecar \
    && RUSTFLAGS="-C target-feature=+crt-static" cargo build --release \
       -p daimyo-exec --target x86_64-unknown-linux-gnu \
    && mv target/x86_64-unknown-linux-gnu/release/daimyo-exec target/release/daimyo-exec \
    && strip target/release/daimyo-exec \
    && ls -la target/release/daimyo-sidecar target/release/daimyo-exec

FROM native-sources AS builder-server
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    cargo build --release --bin daimyo-server \
    && strip target/release/daimyo-server \
    && ls -la target/release/daimyo-server

FROM native-sources AS builder-ctl
# The commit daimyoctl pairs its default conformance sidecar image with.
ARG DAIMYO_GIT_SHA=""
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    cargo build --release --bin daimyoctl \
    && strip target/release/daimyoctl \
    && ls -la target/release/daimyoctl

# ---------------------------------------------------------------------------
# Molecule components (spec 2026-10-25-molecule-runtime-design.md, D-M2): the
# wasm registry the runner serves — molecule-agent plus the command
# components — built from the same pinned, patched source as the native
# Cargo dependencies above.
# Its toolchain (wasi-sdk, cmake, componentize-py's glibc 2.39) is newer than
# the bookworm builder's, so this stage is separate from `cacher`/`builder`.
# ---------------------------------------------------------------------------
FROM docker.io/library/rust:1.100.0-trixie@sha256:e84068000361bf3d4a5ba2b7647f62893528b1eb9f847d7a23b493f5ce8ea254 AS components-base
ENV CARGO_HOME=/var/cache/cargo
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates curl perl pkg-config unzip xz-utils
RUN rustup target add wasm32-wasip1 wasm32-wasip2
ARG CARGO_BUILD_JOBS

# Standalone heavy commands (jq, rg, sqlite3) depend only on `tools/` and their
# own `commands/<name>/` directories — cached across `crates/`, `agents/`,
# `wit/`, and `commands/js/` changes.
FROM components-base AS components-static
COPY --from=molecule-source /src/.daimyo-sources/molecule/tools/ /molecule/tools/
COPY --from=molecule-source /src/.daimyo-sources/molecule/commands/jq/ /molecule/commands/jq/
COPY --from=molecule-source /src/.daimyo-sources/molecule/commands/rg/ /molecule/commands/rg/
COPY --from=molecule-source /src/.daimyo-sources/molecule/commands/sqlite3/ /molecule/commands/sqlite3/
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    --mount=type=cache,target=/root/.cache \
    cd /molecule \
    && bash tools/fetch-tool.sh wasi-sdk \
    && bash commands/jq/build.sh \
    && bash commands/rg/build.sh \
    && bash commands/sqlite3/build.sh \
    && mkdir -p /out \
    && cp -a target/components/. /out/ \
    && rm -rf target .tools commands/*/target commands/*/.tools

# Git command (libgit2 + git2) depends on `tools/`, `wit/`, and `commands/git/`,
# and builds in parallel with `components-static`, `components-python3`, `components-js`.
FROM components-base AS components-git
COPY --from=molecule-source /src/.daimyo-sources/molecule/tools/ /molecule/tools/
COPY --from=molecule-source /src/.daimyo-sources/molecule/wit/ /molecule/wit/
COPY --from=molecule-source /src/.daimyo-sources/molecule/commands/git/ /molecule/commands/git/
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    --mount=type=cache,target=/root/.cache \
    cd /molecule \
    && bash tools/fetch-tool.sh wasi-sdk \
    && bash tools/fetch-tool.sh cmake \
    && bash commands/git/build.sh \
    && mkdir -p /out \
    && cp -a target/components/. /out/ \
    && rm -rf target .tools commands/*/target commands/*/.tools

# Python3 command depends only on `commands/python3/` and `wit/`.
FROM components-base AS components-python3
COPY --from=molecule-source /src/.daimyo-sources/molecule/wit/ /molecule/wit/
COPY --from=molecule-source /src/.daimyo-sources/molecule/commands/python3/ /molecule/commands/python3/
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    --mount=type=cache,target=/root/.cache \
    cd /molecule \
    && bash commands/python3/build.sh \
    && mkdir -p /out \
    && cp -a target/components/. /out/ \
    && rm -rf target .tools commands/*/target commands/*/.tools

# JS/Code Mode command depends only on `commands/js/` and `wit/`.
FROM components-base AS components-js
COPY --from=molecule-source /src/.daimyo-sources/molecule/wit/ /molecule/wit/
COPY --from=molecule-source /src/.daimyo-sources/molecule/commands/js/ /molecule/commands/js/
RUN --mount=type=cache,target=/root/.cache \
    --mount=type=cache,target=/root/.npm \
    cd /molecule \
    && bash commands/js/build.sh \
    && mkdir -p /out \
    && cp -a target/components/. /out/ \
    && rm -rf target .tools commands/*/target commands/*/.tools commands/*/node_modules

# uutils coreutils (`coreutils@=0.12.0` wasm32-wasip2) is pinned independently
# of molecule sources so crates/molecule or molecule-agent edits never trigger
# a 30+ minute coreutils or molecule-host recompile.
FROM components-base AS components-coreutils
ARG WASMTIME_VERSION=48.0.3
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    cargo install coreutils@=0.12.0 --locked --no-default-features --features feat_wasm \
      --target wasm32-wasip2 --root /opt/coreutils-wasm \
    && mkdir -p /out \
    && cp /opt/coreutils-wasm/bin/coreutils.wasm /out/coreutils.wasm \
    && curl -fsSL "https://github.com/bytecodealliance/wasmtime/releases/download/v${WASMTIME_VERSION}/wasmtime-v${WASMTIME_VERSION}-x86_64-linux.tar.xz" \
       | tar -xJ -C /tmp --strip-components=1 "wasmtime-v${WASMTIME_VERSION}-x86_64-linux/wasmtime" \
    && /tmp/wasmtime run /out/coreutils.wasm --list | grep -v -x coreutils > /out/coreutils.names \
    && test -s /out/coreutils.names \
    && rm -rf /tmp/wasmtime /opt/coreutils-wasm

# Workspace-coupled Rust components (`bash`, `molecule-agent`) — builds in ~2m
# without touching coreutils or molecule-host.
FROM components-base AS components-agent
COPY --from=molecule-source /src/.daimyo-sources/molecule/ /molecule/
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    --mount=type=cache,target=/root/.cache \
    cd /molecule \
    && bash commands/bash/build.sh \
    && bash agents/molecule-agent/build.sh \
    && mkdir -p /out \
    && cp -a target/components/. /out/ \
    && rm -rf target .tools commands/*/target commands/*/.tools

FROM components-base AS no-previous-molecule
RUN mkdir -p /opt/molecule/components/agents

FROM ${PREVIOUS_MOLECULE_IMAGE} AS previous-molecule

FROM components-base AS components
RUN mkdir -p /molecule/target/components
COPY --from=components-static /out/ /molecule/target/components/
COPY --from=components-git /out/ /molecule/target/components/
COPY --from=components-python3 /out/ /molecule/target/components/
COPY --from=components-js /out/ /molecule/target/components/
COPY --from=components-coreutils /out/ /molecule/target/components/
COPY --from=components-agent /out/ /molecule/target/components/
COPY --from=previous-molecule /opt/molecule/components/agents/ /tmp/prev-agents/
# The agent is not a command: molecule's Registry loads every top-level
# .wasm as a command, so the agent moves to agents/, which the runner indexes
# by sha256. The pin file next to it is what operators copy into the chart's
# molecule.agentComponent. Retain at most one verified previous agent component
# so rolling runner upgrades continue serving the prior pin during transition.
# The `precompiled-components` stage below runs `daimyo-molecule --precompile`
# so `.cwasm` artifacts ship pre-baked in the image for sub-second cold boot on
# a read-only rootfs.
# Pinned TLA+ model checker (WASI P2 command component) for Marrow's model gate.
ARG EVERYSTATE_URL=https://github.com/shedrachokonofua/everystate/releases/download/v0.4.5-marrow.1/everystate.wasm
ARG EVERYSTATE_SHA256=7d81d321fce62577bf5efc19fb7ca26e599cf1706c6c25b2f7554084d414589f
RUN curl -fsSL "${EVERYSTATE_URL}" -o /molecule/target/components/everystate.wasm \
    && echo "${EVERYSTATE_SHA256}  /molecule/target/components/everystate.wasm" | sha256sum -c -
RUN set -eu; \
    cd /molecule/target/components; \
    mkdir -p agents; \
    mv molecule-agent.wasm agents/molecule-agent.wasm; \
    new_hex="$(sha256sum agents/molecule-agent.wasm | cut -d' ' -f1)"; \
    printf 'molecule-agent@sha256:%s\n' "$new_hex" > agents/molecule-agent.sha256; \
    if [ -e /tmp/prev-agents/molecule-agent.wasm ] || [ -e /tmp/prev-agents/molecule-agent.sha256 ]; then \
      [ -f /tmp/prev-agents/molecule-agent.wasm ] && [ -f /tmp/prev-agents/molecule-agent.sha256 ] \
        || { echo "Incomplete previous agent files in /tmp/prev-agents" >&2; exit 1; }; \
      prev_pin="$(tr -d '\r\n' < /tmp/prev-agents/molecule-agent.sha256)"; \
      prev_hex="$(sha256sum /tmp/prev-agents/molecule-agent.wasm | cut -d' ' -f1)"; \
      [ "$prev_pin" = "molecule-agent@sha256:${prev_hex}" ] \
        || { echo "Previous agent pin ($prev_pin) != sha256(molecule-agent.wasm) ($prev_hex)" >&2; exit 1; }; \
      if [ "$prev_hex" != "$new_hex" ]; then \
        cp /tmp/prev-agents/molecule-agent.wasm "agents/previous-${prev_hex}.wasm"; \
        printf 'molecule-agent@sha256:%s\n' "$prev_hex" > agents/previous-molecule-agent.sha256; \
      elif [ -f /tmp/prev-agents/previous-molecule-agent.sha256 ]; then \
        older_pin="$(tr -d '\r\n' < /tmp/prev-agents/previous-molecule-agent.sha256)"; \
        case "$older_pin" in \
          molecule-agent@sha256:*) older_hex="${older_pin#molecule-agent@sha256:}" ;; \
          *) echo "Invalid previous-molecule-agent.sha256: $older_pin" >&2; exit 1 ;; \
        esac; \
        [ "${#older_hex}" -eq 64 ] && [ -z "$(printf '%s' "$older_hex" | tr -d '0-9a-f')" ] \
          || { echo "Invalid previous agent digest: $older_hex" >&2; exit 1; }; \
        [ -f "/tmp/prev-agents/previous-${older_hex}.wasm" ] \
          || { echo "Missing /tmp/prev-agents/previous-${older_hex}.wasm" >&2; exit 1; }; \
        older_actual="$(sha256sum "/tmp/prev-agents/previous-${older_hex}.wasm" | cut -d' ' -f1)"; \
        [ "$older_actual" = "$older_hex" ] \
          || { echo "Previous agent wasm digest ($older_actual) != ($older_hex)" >&2; exit 1; }; \
        if [ "$older_hex" != "$new_hex" ]; then \
          cp "/tmp/prev-agents/previous-${older_hex}.wasm" "agents/previous-${older_hex}.wasm"; \
          printf 'molecule-agent@sha256:%s\n' "$older_hex" > agents/previous-molecule-agent.sha256; \
        fi; \
      fi; \
    fi; \
    rm -rf /tmp/prev-agents; \
    ls -la . agents

FROM native-sources AS builder-molecule
RUN --mount=type=cache,id=daimyo-cargo-home-v1,target=/var/cache/cargo,sharing=shared \
    cargo build --release --bin daimyo-molecule \
    && strip target/release/daimyo-molecule \
    && ls -la target/release/daimyo-molecule

# Precompile all command and agent `.wasm` components into `.cwasm` cache files
# using the exact `daimyo-molecule` binary (same wasmtime version + config) so
# runner cold starts deserialize `.cwasm` in <1s instead of Cranelift-compiling
# 16+ components on every pod boot.
FROM builder-molecule AS precompiled-components
COPY --from=components /molecule/target/components/ /opt/molecule/components/
RUN /src/target/release/daimyo-molecule --precompile /opt/molecule/components \
    && find /opt/molecule/components -name '*.cwasm' -exec chmod 0644 {} + \
    && ls -la /opt/molecule/components /opt/molecule/components/agents

# ---------------------------------------------------------------------------
# Runtimes: one distroless target per binary.
# ---------------------------------------------------------------------------
FROM ${SERVER_SOURCE} AS server-source
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS server
COPY --from=server-source /src/target/release/daimyo-server /daimyo-server
USER nonroot
EXPOSE 8080 9090
ENTRYPOINT ["/daimyo-server"]

FROM ${SIDECAR_SOURCE} AS sidecar-source
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS sidecar
COPY --from=sidecar-source /src/target/release/daimyo-sidecar /daimyo-sidecar
COPY --from=sidecar-source /src/target/release/daimyo-exec /daimyo-exec
USER nonroot
ENTRYPOINT ["/daimyo-sidecar"]

FROM ${CTL_SOURCE} AS ctl-source
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS ctl
COPY --from=ctl-source /src/target/release/daimyoctl /daimyoctl
USER nonroot
ENTRYPOINT ["/daimyoctl"]

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS molecule-runtime
ARG DAIMYO_GIT_SHA=""
COPY --from=builder-molecule /src/target/release/daimyo-molecule /usr/local/bin/daimyo-molecule
COPY --from=precompiled-components /opt/molecule/components/ /opt/molecule/components/
COPY --from=molecule-rev /tmp/molecule.rev /opt/molecule/molecule-source.rev
LABEL org.opencontainers.image.revision="${DAIMYO_GIT_SHA}"
USER nonroot
EXPOSE 8090 9090
ENTRYPOINT ["/usr/local/bin/daimyo-molecule"]

FROM builder-molecule AS verify-dir
RUN mkdir -p /verify && chown 65532:65532 /verify

# Gate publishing the Molecule image on a real cold launch + guest turn for both
# organizations (and 409 refusal of a missing digest) inside the distroless
# runtime image as nonroot, before any image push or `:main` tag advance.
FROM molecule-runtime AS verify-molecule
COPY --from=verify-dir --chown=65532:65532 /verify /verify
USER nonroot
ENV TMPDIR=/verify
RUN ["/usr/local/bin/daimyo-molecule", "--verify-launch", "--components", "/opt/molecule/components", "--expect-agent-file", "/opt/molecule/components/agents/molecule-agent.sha256", "--orgs", "personal,seven30", "--runs", "/verify/runs", "--write-report", "/verify/report.json"]

FROM molecule-runtime AS molecule
COPY --from=verify-molecule --chown=0:0 /verify/report.json /opt/molecule/verify-launch.json
USER nonroot
EXPOSE 8090 9090
ENTRYPOINT ["/usr/local/bin/daimyo-molecule"]
