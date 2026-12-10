# Build from the repository root:
#   docker build -f scripts/memory_eval/Dockerfile .
#
# One image runs the memory eval (`python3 -m memory_eval run …`) and serves
# its issuer's discovery document and JWKS (`python3 -m memory_eval issuer`).
# The harness is standard library only; `cryptography` is for the issuer's
# ES256 key. Runs as uid 65534 with a read-only root filesystem: results go
# to a mounted directory (`--out`) and the dataset cache to
# `MEMORY_EVAL_CACHE`.
FROM docker.io/library/python:3.12-slim AS runtime
RUN --mount=type=cache,target=/root/.cache/pip \
    python -m venv /opt/venv \
    && /opt/venv/bin/pip install cryptography==44.0.0 \
    && chmod -R a+rX /opt/venv
COPY scripts/memory_eval /app/memory_eval
RUN chmod -R a+rX /app
WORKDIR /app
ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["python3", "-m", "memory_eval"]

FROM runtime AS verify
RUN test "$(id -u)" = 65534 \
    && python3 -m unittest memory_eval.test_memory_eval \
    && touch /tmp/verified

FROM runtime
COPY --from=verify /tmp/verified /opt/venv/verified
