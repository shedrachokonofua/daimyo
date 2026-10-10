# Daimyo images (spec §18, plan M1 Task 13).
#
# Three binaries, three distroless runtimes:
#
#   docker build --target server  -t daimyo-server:latest .
#   docker build --target sidecar -t daimyo-sidecar:latest .
#   docker build --target ctl     -t daimyoctl:latest .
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

# ---------------------------------------------------------------------------
# Planner: dependency recipe for the chef layer.
# ---------------------------------------------------------------------------
FROM docker.io/library/rust:1.97-bookworm AS planner
WORKDIR /src
RUN cargo install --locked --version 0.1.71 cargo-chef
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY bins/ bins/
RUN cargo chef prepare --recipe-path /tmp/recipe.json

# ---------------------------------------------------------------------------
# Cacher: third-party deps compiled once, reused across source edits.
# ---------------------------------------------------------------------------
FROM docker.io/library/rust:1.97-bookworm AS cacher
WORKDIR /src
ENV SQLX_OFFLINE=true \
    CARGO_TERM_COLOR=never
RUN cargo install --locked --version 0.1.71 cargo-chef
COPY --from=planner /tmp/recipe.json /tmp/recipe.json
COPY Cargo.toml Cargo.lock ./
RUN cargo chef cook --release --recipe-path /tmp/recipe.json

# ---------------------------------------------------------------------------
# Builders: one per binary, so `docker build --target sidecar` compiles only
# the sidecar's subgraph. The server and ctl builders additionally need the
# committed `.sqlx/` offline query cache (`SQLX_OFFLINE=true` is set in the
# cacher stage).
# ---------------------------------------------------------------------------
FROM cacher AS builder-sidecar
COPY crates/ crates/
COPY bins/ bins/
COPY .sqlx/ .sqlx/
RUN cargo build --release --bin daimyo-sidecar \
    && strip target/release/daimyo-sidecar \
    && ls -la target/release/daimyo-sidecar

FROM cacher AS builder-server
COPY crates/ crates/
COPY bins/ bins/
COPY .sqlx/ .sqlx/
RUN cargo build --release --bin daimyo-server \
    && strip target/release/daimyo-server \
    && ls -la target/release/daimyo-server

FROM cacher AS builder-ctl
COPY crates/ crates/
COPY bins/ bins/
COPY .sqlx/ .sqlx/
# The commit daimyoctl pairs its default conformance sidecar image with.
ARG DAIMYO_GIT_SHA=""
RUN cargo build --release --bin daimyoctl \
    && strip target/release/daimyoctl \
    && ls -la target/release/daimyoctl

# ---------------------------------------------------------------------------
# Runtimes: one distroless target per binary.
# ---------------------------------------------------------------------------
FROM gcr.io/distroless/cc-debian12:nonroot AS server
COPY --from=builder-server /src/target/release/daimyo-server /daimyo-server
USER nonroot
EXPOSE 8080 9090
ENTRYPOINT ["/daimyo-server"]

FROM gcr.io/distroless/cc-debian12:nonroot AS sidecar
COPY --from=builder-sidecar /src/target/release/daimyo-sidecar /daimyo-sidecar
USER nonroot
ENTRYPOINT ["/daimyo-sidecar"]

FROM gcr.io/distroless/cc-debian12:nonroot AS ctl
COPY --from=builder-ctl /src/target/release/daimyoctl /daimyoctl
USER nonroot
ENTRYPOINT ["/daimyoctl"]
